import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import { Injectable } from '@nestjs/common';
import { KFLogger } from '@kineticflux/logger';
import { internalHmacCanonicalStringV2 } from '@kineticflux/shared-dto/network';
import { parseNumericEnv } from '../bootValidation.js';

/**
 * Resolves a flow run's owning organizationId so the SSE controller can gate
 * subscriptions by run↔org ownership (security audit CRIT-G1).
 *
 * The gateway has no DB of its own (deliberately Redis-only), so rather than
 * duplicate the TypeORM entity layer it calls svc's internal ownership endpoint
 * (`GET /internal/runs/:id/owner`) over the existing SVC_INTERNAL_TOKEN channel.
 *
 * Auth matches every other svc `/internal/*` consumer: a Bearer SVC_INTERNAL_TOKEN
 * plus the v2 HMAC headers (canonical string
 * `method\npath\ntimestamp\nnonce\nsha256hex(body)`, HMAC-SHA256 keyed by the
 * token) built via shared-dto's `internalHmacCanonicalStringV2` — the single
 * source of truth svc's verifier (`svc/src/artifacts/guards/hmac-verifier.ts`)
 * and the runner signer also consume, so the canonical string cannot drift by
 * hand. See `buildHmacHeaders` below. (RE-1 cutover 2026-06-04 — svc verifies
 * v2 only.)
 *
 * Fails CLOSED: any misconfiguration, network error, non-2xx, or unparseable
 * body resolves to `null` (treated as "not owned" by the controller → 403).
 */

/** Shape for entries in the in-memory ownership cache. */
interface CacheEntry {
  org: string | null;
  expiresAt: number;
}

/** Per-org miss-counter entry for the SSE-GW-7 rate-limiter. */
interface MissCounter {
  count: number;
  windowStart: number;
}

@Injectable()
export class RunOwnershipService {
  /** Per-request timeout for the internal call. Override via env for slow envs. */
  private readonly timeoutMs = parseNumericEnv('SVC_INTERNAL_TIMEOUT_MS', 5000);

  /**
   * Positive-hit TTL: run→org is immutable once assigned, so 5 minutes is safe.
   * Override via SVC_RUN_OWNER_CACHE_TTL_MS.
   */
  private readonly cacheTtlMs = parseNumericEnv('SVC_RUN_OWNER_CACHE_TTL_MS', 5 * 60 * 1000);

  /**
   * Negative-hit TTL: don't pin a not-yet-existing run forever — it may be
   * created soon after the first miss. Override via SVC_RUN_OWNER_NEG_CACHE_TTL_MS.
   */
  private readonly negCacheTtlMs = parseNumericEnv('SVC_RUN_OWNER_NEG_CACHE_TTL_MS', 5000);

  /** Cap to bound memory usage in long-running gateway processes.
   * Env-overridable (SVC_RUN_OWNER_CACHE_MAX_SIZE) so the hard cap is tunable
   * and testable. */
  private readonly cacheMaxSize = parseNumericEnv('SVC_RUN_OWNER_CACHE_MAX_SIZE', 10_000);

  // SSE-GW-7: Per-org miss-rate limiter. An authenticated org member who probes
  // distinct non-owned run UUIDs drives one svc internal call per distinct miss
  // (the 5s negative TTL means each distinct UUID triggers a fresh fetch within
  // its window). The limiter caps how many cache-miss fetches a single org can
  // drive within a fixed window (anchored at the first miss). This counter is
  // in-process only — multi-replica deployments do not aggregate across
  // instances, so the effective cap is N×maxMissesPerWindow for N replicas.
  // Unlike this limiter, the per-org SSE *connection* cap is Redis-backed
  // (OrgSlotAccountingService ZSET) and therefore cluster-global; the
  // per-instance miss limiter is an accepted advisory approximation (moving it
  // to a Redis INCR+EXPIRE would unify the two scopes).
  private readonly maxMissesPerWindow = parseNumericEnv('SVC_RUN_OWNER_MAX_MISSES', 20);
  private readonly missWindowMs = parseNumericEnv('SVC_RUN_OWNER_MISS_WINDOW_MS', 60_000);
  /** orgId → { count, windowStart }. Pruned lazily on each access for the same org. */
  private readonly orgMissCounters = new Map<string, MissCounter>();

  /** In-memory TTL cache: flowRunId → { org, expiresAt }. */
  private readonly cache = new Map<string, CacheEntry>();

  /**
   * SSE-PERF-005: in-flight ownership lookups, keyed by flowRunId. When several
   * org members open the stream for the same run simultaneously (a team watching
   * a run start), the first cache-miss registers its Promise here and every
   * concurrent miss awaits the SAME promise instead of firing its own
   * HMAC-signed svc call — collapsing an N-way fan-out to one request and
   * charging the per-org miss-rate limiter once per distinct fetch, not once per
   * viewer (which previously let a burst of legitimate concurrent viewers burn
   * the miss budget and get spuriously 403'd).
   */
  private readonly inflight = new Map<string, Promise<string | null>>();

  constructor(private readonly logger: KFLogger) {}

  /** Current number of cached ownership entries (memory-bounding observability). */
  get cacheEntryCount(): number {
    return this.cache.size;
  }

  /**
   * SSE-GW-7: Checks and increments the per-org miss counter. Returns false if the
   * org has exceeded the miss-rate cap and the caller should short-circuit to null.
   * Pass orgId only when doing a cache-miss fetch (not on positive cache hits).
   */
  private checkAndIncrMissRate(orgId: string): boolean {
    const now = Date.now();
    const entry = this.orgMissCounters.get(orgId);
    if (!entry || now - entry.windowStart >= this.missWindowMs) {
      // New window: reset counter.
      this.orgMissCounters.set(orgId, { count: 1, windowStart: now });
      return true; // allowed
    }
    if (entry.count >= this.maxMissesPerWindow) {
      this.logger.warn('Run-ownership miss-rate limit reached; suppressing fetch (SSE-GW-7)', {
        orgId,
        misses: entry.count,
        windowMs: this.missWindowMs,
      });
      return false; // rate-limited
    }
    entry.count += 1;
    return true; // allowed
  }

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
   * @param orgId      Optional caller's org (used by the SSE-GW-7 miss-rate limiter).
   *                   When supplied, cache-miss fetches are gated against the per-org
   *                   cap; cache hits bypass the limiter.
   */
  async getRunOrg(flowRunId: string, requestId?: string, orgId?: string): Promise<string | null> {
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

    // SSE-PERF-005: coalesce concurrent misses for the same run. If a lookup is
    // already in flight, await it instead of firing a duplicate svc call — and
    // skip the miss-rate charge below, so concurrent viewers of one run count as
    // a single miss.
    const existing = this.inflight.get(flowRunId);
    if (existing) return existing;

    // SSE-GW-7: Gate cache-miss fetches against the per-org miss-rate limit.
    // Cache hits (above) and coalesced in-flight callers bypass the limiter —
    // only a NEW distinct fetch counts.
    if (orgId && !this.checkAndIncrMissRate(orgId)) {
      return null; // rate-limited; fail-closed
    }

    const lookup = this.fetchOwner(flowRunId, requestId, parsed, token);
    this.inflight.set(flowRunId, lookup);
    try {
      return await lookup;
    } finally {
      this.inflight.delete(flowRunId);
    }
  }

  /**
   * Performs the actual HMAC-signed svc ownership fetch and caches the result.
   * Extracted so getRunOrg can coalesce concurrent callers onto one call
   * (SSE-PERF-005). `parsed` is the already-validated, path-less origin and
   * `token` the (already-non-empty) internal token.
   */
  private async fetchOwner(flowRunId: string, requestId: string | undefined, parsed: URL, token: string): Promise<string | null> {
    // HMAC boundary note (SSE-GW-10): flowRunId is UUID-constrained by ParseUUIDPipe
    // (controller), so encodeURIComponent produces an identical byte sequence to the raw
    // UUID — no percent-encoding occurs. svc reconstructs the signed path from request.url's
    // pathname (which URL-decodes on parse), so both sides are byte-identical for UUIDs.
    // IF non-UUID ids are ever introduced, this derivation and svc's pathname extraction
    // MUST be unified in a shared helper (internalHmacCanonicalString covers format,
    // not path derivation). See SSE-GW-10.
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
      // Keep the logged surface minimal: never attach the token or full URL to
      // the error. NOTE: `err` is an Error instance, which KFLogger's key-based
      // redactor does NOT scrub (it only redacts credential-shaped keys on plain
      // objects) — so nothing credential-bearing may be attached to a logged
      // error here.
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
    if (this.cache.size >= this.cacheMaxSize) {
      this.cache.clear();
    }
    this.cache.set(flowRunId, { org, expiresAt });
  }

  /**
   * v2 internal HMAC headers — canonical string
   * `method\npath\ntimestamp\nnonce\nsha256hex(body)`, built via the shared
   * `internalHmacCanonicalStringV2` (SEC-3 single source of truth, the same
   * helper svc's verifier and the runner signer use). Cannot drift from svc.
   *
   * The ownership probe is always a bodyless GET, so the body hash is
   * sha256(''); a fresh nonce is minted per request. (RE-1 cutover 2026-06-04 —
   * svc verifies v2 only.)
   */
  private buildHmacHeaders(token: string, method: string, path: string, requestId?: string): Record<string, string> {
    const ts = String(Math.floor(Date.now() / 1000));
    const nonce = randomBytes(16).toString('hex');
    const bodyHash = createHash('sha256').update('').digest('hex');
    const sig = createHmac('sha256', token)
      .update(internalHmacCanonicalStringV2(method, path, ts, nonce, bodyHash))
      .digest('hex');
    return {
      Authorization: `Bearer ${token}`,
      'X-Internal-Timestamp': ts,
      'X-Internal-Nonce': nonce,
      'X-Internal-Sig-Version': '2',
      'X-Internal-Signature': sig,
      // OWN-3: use caller-supplied requestId for correlation, or mint a fresh one.
      'X-Request-Id': requestId ?? randomUUID(),
    };
  }
}
