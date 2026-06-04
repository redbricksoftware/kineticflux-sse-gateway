import { Controller, Get, Inject, ServiceUnavailableException } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { COMMAND_REDIS } from '../redis/tokens.js';

// SSE-GW-6: /health and /ready are intentionally unauthenticated — standard
// k8s liveness/readiness probe targets. /ready reflects Redis reachability.
// These endpoints MUST be restricted at the infrastructure layer (LB/ingress
// source-IP allowlist or k8s NetworkPolicy) to prevent internet-visible Redis
// state inference. In k8s, configure the liveness/readiness probe on the Pod
// spec so the kubelet calls these directly; restrict the LB rule so external
// traffic cannot reach /health or /ready. See ops runbook: sse-gateway deployment.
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
      return { status: 'ok' };
    } catch {
      throw new ServiceUnavailableException('redis unavailable');
    }
  }
}
