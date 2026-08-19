import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import request from 'supertest';
import { ChaosTcpProxy } from './support/chaosProxy.js';
import { waitUntil } from './support/sseClient.js';
import { bootGateway, type BootedGateway } from './support/bootGateway.js';

/**
 * RES-X-7 scenario 1 — **Redis down at boot**.
 *
 * Pins the liveness/readiness split the k8s probe contract depends on
 * (health.controller.ts, SSE-GW-6 + RES-SSE-3):
 *   - the process must BOOT even though its only stateful dependency is
 *     unreachable — a gateway that crashed here would never come back on its
 *     own once Redis returned, it would just crash-loop;
 *   - `GET /health` (liveness) must answer 200 — the process is alive, so the
 *     kubelet must NOT restart it;
 *   - `GET /ready` (readiness) must answer 503 — the pod cannot serve streams,
 *     so it must be pulled out of the load-balancer rotation;
 *   - and once Redis returns, `/ready` must FLIP BACK to 200 with no restart.
 *     That last assertion is what makes the first three non-vacuous: a /ready
 *     that were hard-wired to 503, or an ioredis client that gave up retrying,
 *     would pass the outage half and fail here.
 *
 * SVC_INTERNAL_URL is deliberately unset so /ready's svc-reachability probe is
 * skipped (health.controller.ts `checkSvcReachable` early-returns) — this
 * scenario isolates the REDIS signal. svc-unreachability has its own spec.
 */
describe('CHAOS: Redis down at boot (RES-X-7 / RES-SSE-1)', () => {
  jest.setTimeout(180_000);

  let container: StartedRedisContainer;
  let proxy: ChaosTcpProxy;
  let booted: BootedGateway;

  beforeAll(async () => {
    container = await new RedisContainer('redis:7-alpine').start();
    // Redis is running, but the address the gateway is configured with is
    // UNBOUND — every connect gets ECONNREFUSED, exactly as if the Redis
    // process were dead when the gateway started.
    proxy = await ChaosTcpProxy.startDown(container.getHost(), container.getMappedPort(6379));

    process.env.STREAM_REDIS_URL = proxy.redisUrl;
    delete process.env.REDIS_URL;
    delete process.env.SVC_INTERNAL_URL;
    delete process.env.SVC_INTERNAL_TOKEN;
    // Keep the failing PING bounded so /ready answers promptly instead of
    // sitting on ioredis's offline queue (SSE-PERF-004's whole point).
    process.env.SSE_REDIS_COMMAND_TIMEOUT_MS = '2000';

    booted = await bootGateway();
  });

  afterAll(async () => {
    try {
      // Restore connectivity BEFORE app.close(): RedisLifecycle.onModuleDestroy
      // issues QUIT on both clients, and the subscriber's maxRetriesPerRequest:null
      // means a QUIT sent into a dead connection can pend indefinitely.
      await proxy?.up().catch(() => undefined);
      if (booted) {
        await Promise.race([booted.close(), new Promise<void>((r) => setTimeout(r, 15_000))]);
      }
    } finally {
      await proxy?.close().catch(() => undefined);
      await container?.stop().catch(() => undefined);
    }
  });

  it('boots to a listening HTTP server despite Redis being unreachable', () => {
    expect(booted.port).toBeGreaterThan(0);
    expect(booted.server.listening).toBe(true);
  });

  it('GET /health answers 200 (liveness: the process is alive, do not restart it)', async () => {
    const res = await request(booted.server).get('/health').expect(200);
    expect(res.body).toEqual({ status: 'ok' });
  });

  it('GET /ready answers 503 (readiness: cannot serve streams, pull from rotation)', async () => {
    const res = await request(booted.server).get('/ready').expect(503);
    // Never echoes the Redis host/URL back to an unauthenticated prober (SSE-GW-6).
    expect(JSON.stringify(res.body)).not.toContain(String(proxy.port));
    expect(res.body).toMatchObject({ statusCode: 503 });
  });

  it('GET /ready flips back to 200 once Redis returns — no process restart', async () => {
    await proxy.up();
    await waitUntil(
      '/ready to recover to 200 after Redis came back',
      async () => {
        const res = await request(booted.server).get('/ready');
        return res.status === 200;
      },
      60_000,
      500,
    );
    // Same process, same port — recovery was in-place, not a restart.
    expect(booted.server.listening).toBe(true);
    await request(booted.server).get('/health').expect(200);
  });
});
