import { Controller, Get, Inject, ServiceUnavailableException } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { COMMAND_REDIS } from '../redis/tokens.js';
import { parseNumericEnv } from '../bootValidation.js';

// SSE-GW-6: /health and /ready are intentionally unauthenticated — standard
// k8s liveness/readiness probe targets. /ready reflects Redis reachability
// AND (RES-SSE-3) svc reachability — the run-ownership check's dependency —
// so a pod that will 403/503 every new stream because svc is down is taken
// out of rotation instead of looking healthy. These endpoints MUST be
// restricted at the infrastructure layer (LB/ingress source-IP allowlist or
// k8s NetworkPolicy) to prevent internet-visible Redis/svc state inference.
// In k8s, configure the liveness/readiness probe on the Pod spec so the
// kubelet calls these directly; restrict the LB rule so external traffic
// cannot reach /health or /ready. See ops runbook: sse-gateway deployment.
@Controller()
export class HealthController {
  constructor(@Inject(COMMAND_REDIS) private readonly redis: Redis) {}

  @Get('health')
  check(): { status: string } {
    return { status: 'ok' };
  }

  @Get('ready')
  async ready(): Promise<{ status: string }> {
    try {
      await this.redis.ping();
    } catch {
      throw new ServiceUnavailableException('redis unavailable');
    }
    await this.checkSvcReachable();
    return { status: 'ok' };
  }

  /**
   * RES-SSE-3: readiness must also reflect svc reachability — the dependency
   * of RunOwnershipService's ownership check (runOwnership.service.ts).
   * Without this, /ready reported healthy while svc was down and every NEW
   * subscription 403/503'd only once a client had already been routed here.
   *
   * SVC_INTERNAL_URL is required outside development (validateSvcInternalUrl,
   * bootValidation.ts) and is path-less by contract, so `/health` is joined
   * onto it directly — svc's PUBLIC, unauthenticated `GET /health`
   * (svc/src/app.controller.ts) used purely for reachability, NOT the
   * internal `/internal/runs/:id/owner` surface this check stands in for.
   * Unset SVC_INTERNAL_URL (dev-only, per validateSvcInternalUrl) skips the
   * check entirely.
   *
   * Every failure mode (network error, non-2xx, or timeout) collapses to the
   * SAME generic message — never the configured URL/host — so an
   * unauthenticated probe response cannot be used to infer internal network
   * topology (mirrors the SSE-GW-6 posture already applied to the Redis check
   * above, which also never echoes connection details).
   */
  private async checkSvcReachable(): Promise<void> {
    const baseUrl = process.env.SVC_INTERNAL_URL;
    if (!baseUrl) return;
    const timeoutMs = parseNumericEnv('SVC_HEALTH_TIMEOUT_MS', 1500);
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const resp = await fetch(new URL('/health', baseUrl), { method: 'GET', signal: controller.signal });
      // Release the socket promptly even though the body is never read (mirrors
      // runOwnership.service.ts's discardBody — an unconsumed undici Response
      // body keeps its connection out of the pool until GC).
      void resp.body?.cancel().catch(() => undefined);
      if (!resp.ok) throw new Error(`svc health returned ${resp.status}`);
    } catch {
      throw new ServiceUnavailableException('svc not reachable');
    } finally {
      clearTimeout(timer);
    }
  }
}
