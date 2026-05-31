import { createHmac, randomUUID } from 'node:crypto';
import { Injectable } from '@nestjs/common';
import { KFLogger } from '@kineticflux/logger';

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
@Injectable()
export class RunOwnershipService {
  /** Per-request timeout for the internal call. Override via env for slow envs. */
  private readonly timeoutMs = Number(process.env.SVC_INTERNAL_TIMEOUT_MS ?? 5000);

  constructor(private readonly logger: KFLogger) {}

  /**
   * Returns the run's organizationId, or `null` if the run does not exist or the
   * ownership lookup could not be completed (fail-closed).
   */
  async getRunOrg(flowRunId: string): Promise<string | null> {
    const baseUrl = process.env.SVC_INTERNAL_URL;
    const token = process.env.SVC_INTERNAL_TOKEN;
    if (!baseUrl || !token) {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL or SVC_INTERNAL_TOKEN unset', {
        hasUrl: Boolean(baseUrl),
        hasToken: Boolean(token),
      });
      return null;
    }

    const path = `/internal/runs/${encodeURIComponent(flowRunId)}/owner`;
    const url = new URL(path, baseUrl).toString();
    const headers = this.buildHmacHeaders(token, 'GET', path);

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const resp = await fetch(url, { method: 'GET', headers, signal: controller.signal });
      if (resp.status === 404) return null;
      if (!resp.ok) {
        this.logger.warn('Run-ownership check returned non-2xx', { status: resp.status });
        return null;
      }
      const body = (await resp.json()) as { organizationId?: unknown };
      return typeof body.organizationId === 'string' ? body.organizationId : null;
    } catch (err) {
      // Never log the token or full URL (which would also be safe here, but keep
      // the surface minimal). KFLogger redacts credential-shaped keys regardless.
      this.logger.warn('Run-ownership check failed', { err });
      return null;
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * v1 internal HMAC headers — canonical string `method\npath\ntimestamp`.
   * Mirrors runner/src/worker/hmacSigner.ts (v1 arm).
   */
  private buildHmacHeaders(token: string, method: string, path: string): Record<string, string> {
    const ts = String(Math.floor(Date.now() / 1000));
    const sig = createHmac('sha256', token).update(`${method}\n${path}\n${ts}`).digest('hex');
    return {
      Authorization: `Bearer ${token}`,
      'X-Internal-Timestamp': ts,
      'X-Internal-Signature': sig,
      // Correlation id (not signed); aids tracing the internal call.
      'X-Request-Id': randomUUID(),
    };
  }
}
