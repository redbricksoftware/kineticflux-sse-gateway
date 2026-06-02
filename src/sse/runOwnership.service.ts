import { createHmac, randomUUID } from 'node:crypto';
import { Injectable } from '@nestjs/common';
import { KFLogger } from '@kineticflux/logger';
import { internalHmacCanonicalString } from '@kineticflux/shared-dto/network';

/**
 * Resolves a flow run's owning organizationId so the SSE controller can gate
 * subscriptions by run↔org ownership (security audit CRIT-G1).
 *
 * The gateway has no DB of its own (deliberately Redis-only), so rather than
 * duplicate the TypeORM entity layer it calls svc's internal ownership endpoint
 * (`GET /internal/runs/:id/owner`) over the existing SVC_INTERNAL_TOKEN channel.
 *
 * Auth matches every other svc `/internal/*` consumer: a Bearer SVC_INTERNAL_TOKEN
 * plus the v1 HMAC headers (`method\npath\ntimestamp`, HMAC-SHA256 keyed by the
 * token). The canonical string MUST stay byte-for-byte in sync with the runner's
 * signer (`runner/src/worker/hmacSigner.ts`) and svc's verifier
 * (`svc/src/artifacts/guards/hmac-verifier.ts`).
 *
 * Fails CLOSED: any misconfiguration, network error, non-2xx, or unparseable
 * body resolves to `null` (treated as "not owned" by the controller → 403).
 */

/** Shape for entries in the in-memory ownership cache. */
interface CacheEntry {
  org: string | null;
  expiresAt: number;
}

@Injectable()
export class RunOwnershipService {
  /** Per-request timeout for the internal call. Override via env for slow envs. */
  private readonly timeoutMs = Number(process.env.SVC_INTERNAL_TIMEOUT_MS ?? 5000);

  /**
   * Positive-hit TTL: run→org is immutable once assigned, so 5 minutes is safe.
   * Override via SVC_RUN_OWNER_CACHE_TTL_MS.
   */
  private readonly cacheTtlMs = Number(process.env.SVC_RUN_OWNER_CACHE_TTL_MS ?? 5 * 60 * 1000);

  /**
   * Negative-hit TTL: don't pin a not-yet-existing run forever — it may be
   * created soon after the first miss. Override via SVC_RUN_OWNER_NEG_CACHE_TTL_MS.
   */
  private readonly negCacheTtlMs = Number(process.env.SVC_RUN_OWNER_NEG_CACHE_TTL_MS ?? 5000);

  /** Cap to bound memory usage in long-running gateway processes. */
  private static readonly CACHE_MAX_SIZE = 10_000;

  /** In-memory TTL cache: flowRunId → { org, expiresAt }. */
  private readonly cache = new Map<string, CacheEntry>();

  constructor(private readonly logger: KFLogger) {}

  /**
   * Returns the run's organizationId, or `null` if the run does not exist or the
   * ownership lookup could not be completed (fail-closed).
   *
   * Results are cached: positive for `cacheTtlMs` (run→org is immutable),
   * negative for `negCacheTtlMs` so a not-yet-existing run isn't pinned.
   *
   * @param flowRunId  UUID of the flow run.
   * @param requestId  Optional correlation id threaded from the HTTP request.
   *                   When omitted a fresh UUID is minted. NOT cache-keyed.
   */
  async getRunOrg(flowRunId: string, requestId?: string): Promise<string | null> {
    const baseUrl = process.env.SVC_INTERNAL_URL;
    const token = process.env.SVC_INTERNAL_TOKEN;
    if (!baseUrl || !token) {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL or SVC_INTERNAL_TOKEN unset', {
        hasUrl: Boolean(baseUrl),
        hasToken: Boolean(token),
      });
      return null;
    }

    // OWN-2 (fail-closed): SVC_INTERNAL_URL must be a valid, path-less origin.
    // `new URL(baseUrl)` throws a TypeError on a malformed value (e.g. no scheme);
    // catch it so a misconfig resolves to null (controller → 403), not an uncaught
    // rejection (controller → 500). A path component is also rejected because
    // `new URL(path, base)` would silently discard it when path is absolute.
    let parsed: URL;
    try {
      parsed = new URL(baseUrl);
    } catch {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL is not a valid URL', { baseUrl });
      return null;
    }
    if (parsed.pathname !== '/') {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL must not contain a path component', {
        baseUrl,
      });
      return null;
    }

    // OWN-1: check the in-memory cache before making a network call.
    const cached = this.cache.get(flowRunId);
    if (cached !== undefined && cached.expiresAt > Date.now()) {
      return cached.org;
    }

    const path = `/internal/runs/${encodeURIComponent(flowRunId)}/owner`;
    // Build off the already-parsed (known-valid) origin so it cannot throw uncaught.
    const url = new URL(path, parsed).toString();
    const headers = this.buildHmacHeaders(token, 'GET', path, requestId);

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const resp = await fetch(url, { method: 'GET', headers, signal: controller.signal });
      if (resp.status === 404) {
        // Run does not exist yet — cache with the short negative TTL. Capture `now`
        // at store time so a slow fetch doesn't shave the window.
        this.storeCache(flowRunId, null, Date.now() + this.negCacheTtlMs);
        return null;
      }
      if (!resp.ok) {
        // OWN-4/SEC-2: distinguish 401 (HMAC / token mismatch) from other failures.
        if (resp.status === 401) {
          this.logger.warn('Run-ownership check unauthorized (token mismatch or clock skew >30s/+5s)', { status: resp.status });
        } else {
          this.logger.warn('Run-ownership check returned non-2xx', { status: resp.status });
        }
        return null;
      }
      const body = (await resp.json()) as { organizationId?: unknown };
      const org = typeof body.organizationId === 'string' ? body.organizationId : null;
      // Positive hits cached for the long TTL. A 200 with a bad/missing org
      // (svc schema drift) is treated like the 404 case — short neg TTL — so it
      // isn't pinned and self-heals once svc is fixed. Capture `now` at store time.
      this.storeCache(flowRunId, org, Date.now() + (org !== null ? this.cacheTtlMs : this.negCacheTtlMs));
      return org;
    } catch (err) {
      // Never log the token or full URL (which would also be safe here, but keep
      // the surface minimal). KFLogger redacts credential-shaped keys regardless.
      this.logger.warn('Run-ownership check failed (fetch/parse error)', { err });
      return null;
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Inserts an entry into the cache. Before inserting, sweeps expired entries
   * to bound memory growth. If the map is still at/above the hard cap after the
   * sweep, clears it entirely (prefer a cold cache over unbounded growth).
   */
  private storeCache(flowRunId: string, org: string | null, expiresAt: number): void {
    const now = Date.now();
    // Sweep expired entries first.
    for (const [key, entry] of this.cache) {
      if (entry.expiresAt <= now) {
        this.cache.delete(key);
      }
    }
    // Hard cap: if still at max after sweep, clear entirely.
    if (this.cache.size >= RunOwnershipService.CACHE_MAX_SIZE) {
      this.cache.clear();
    }
    this.cache.set(flowRunId, { org, expiresAt });
  }

  /**
   * v1 internal HMAC headers — canonical string `method\npath\ntimestamp`, built
   * via the shared `internalHmacCanonicalString` (SEC-3 single source of truth, the
   * same helper svc's verifier and the runner signer use). Cannot drift from svc.
   */
  private buildHmacHeaders(token: string, method: string, path: string, requestId?: string): Record<string, string> {
    const ts = String(Math.floor(Date.now() / 1000));
    const sig = createHmac('sha256', token)
      .update(internalHmacCanonicalString(method, path, ts))
      .digest('hex');
    return {
      Authorization: `Bearer ${token}`,
      'X-Internal-Timestamp': ts,
      'X-Internal-Signature': sig,
      // OWN-3: use caller-supplied requestId for correlation, or mint a fresh one.
      'X-Request-Id': requestId ?? randomUUID(),
    };
  }
}
