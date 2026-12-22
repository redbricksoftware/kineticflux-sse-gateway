import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import request from 'supertest';
import { ChaosTcpProxy } from './support/chaosProxy.js';
import { openSse, waitUntil } from './support/sseClient.js';
import { startStubSvc, type StubSvc } from './support/stubSvc.js';
import { bootGateway, signAccessToken, streamRoute, type BootedGateway } from './support/bootGateway.js';

/**
 * RES-X-7 scenario 3 — **svc unreachable** (RES-SSE-2 / RES-SSE-3).
 *
 * Before RES-SSE-2 every failed run-ownership lookup collapsed to the same
 * fail-closed `null`, so an svc outage 403'd new streams IDENTICALLY to a real
 * "that run isn't yours" denial (audit §2). A browser cannot tell those apart:
 * it treats 403 as permanent and stops retrying, so a transient svc blip
 * permanently killed live-run visibility. The fix makes infra-unavailability a
 * DISTINCT 503 + Retry-After.
 *
 * The negative controls are what make that non-vacuous. A gateway that answered
 * 503 for EVERYTHING would pass the first test while destroying the security
 * property the 403 encodes, so this spec also pins that a genuinely unknown run
 * and a genuine cross-org run still get 403 — with svc healthy and answering.
 *
 * Fault injection: the stub svc sits behind an in-process TCP chaos proxy;
 * `down()` refuses connects (ECONNREFUSED), which is what `fetchOwner`'s single
 * bounded retry then exhausts. Redis stays UP throughout — the ownership cache
 * and miss-rate limiter are Redis-backed (RW-POLISH-sse-3) and this scenario is
 * about svc, not Redis.
 */
describe('CHAOS: svc unreachable (RES-X-7 / RES-SSE-2)', () => {
  jest.setTimeout(240_000);

  const ORG = '11111111-1111-4111-8111-111111111111';
  const OTHER_ORG = '22222222-2222-4222-8222-222222222222';

  let container: StartedRedisContainer;
  let redis: Redis;
  let stubSvc: StubSvc;
  let svcProxy: ChaosTcpProxy;
  let booted: BootedGateway;
  let token: string;

  const get = (runId: string): request.Test => request(booted.server).get(streamRoute(ORG, runId)).set('Authorization', `Bearer ${token}`);

  beforeAll(async () => {
    container = await new RedisContainer('redis:7-alpine').start();
    const host = container.getHost();
    const port = container.getMappedPort(6379);
    redis = new Redis({ host, port, maxRetriesPerRequest: 3 });

    stubSvc = await startStubSvc();
    svcProxy = await ChaosTcpProxy.start('127.0.0.1', stubSvc.port);

    process.env.STREAM_REDIS_URL = `redis://${host}:${port}`;
    delete process.env.REDIS_URL;
    process.env.SVC_INTERNAL_URL = svcProxy.httpOrigin;
    process.env.SVC_INTERNAL_TOKEN = 'chaos-internal-token';
    process.env.SSE_REDIS_COMMAND_TIMEOUT_MS = '2000';
    // Keep the two failed connect attempts + the 250ms retry gap well inside the
    // per-request budget; the failure here is ECONNREFUSED, not a hang.
    process.env.SVC_INTERNAL_TIMEOUT_MS = '2000';

    booted = await bootGateway();
    token = await signAccessToken(ORG);
    await redis.flushall();
  });

  afterAll(async () => {
    try {
      if (booted) await Promise.race([booted.close(), new Promise<void>((r) => setTimeout(r, 15_000))]);
    } finally {
      await svcProxy?.close().catch(() => undefined);
      await stubSvc?.close().catch(() => undefined);
      redis?.disconnect();
      await container?.stop().catch(() => undefined);
    }
  });

  // The run used by the outage + cache-replay pair; kept at describe scope so the
  // second test deliberately reuses the FIRST test's cache entry.
  const OUTAGE_RUN = randomUUID();

  it('svc unreachable → 503 + Retry-After on a NEW stream request (NOT 403)', async () => {
    stubSvc.setOwner(OUTAGE_RUN, ORG); // would be a clean 200 if svc were reachable
    await svcProxy.down();

    const res = await get(OUTAGE_RUN).expect(503);
    // A distinguishable, retry-able signal — the browser's EventSource backs off
    // instead of treating a transient blip as a permanent authorization denial.
    expect(res.headers['retry-after']).toBe('5');
    expect(res.status).not.toBe(403);
  });

  it('RES-SSE-3: a same-run retry replays the 503 from the infra-neg cache, with no new svc round trip', async () => {
    // svc is healthy again, but the cached "unavailable" marker is still live —
    // this is the designed behavior (a sustained outage must not re-hammer svc
    // once per client retry) and the Retry-After now reflects the REMAINING
    // cache TTL rather than the fresh-failure default of 5s.
    await svcProxy.up();
    const before = stubSvc.requests.length;

    const res = await get(OUTAGE_RUN).expect(503);
    expect(Number(res.headers['retry-after'])).toBeGreaterThan(5);
    expect(stubSvc.requests.length).toBe(before); // served from cache, svc never contacted
  });

  // ── Negative controls: the 503 must not have swallowed the 403 ────────────────
  it('negative control: a genuinely unknown run still gets 403 while svc is UP', async () => {
    const unknownRun = randomUUID(); // stub answers 404 for anything unregistered
    const before = stubSvc.requests.length;

    await get(unknownRun).expect(403);
    // Proves svc really was consulted — this is an AUTHORITATIVE denial, not the
    // fail-closed path the outage test exercises.
    expect(stubSvc.requests.length).toBeGreaterThan(before);
  });

  it('negative control: a run owned by another org still gets 403 while svc is UP', async () => {
    const foreignRun = randomUUID();
    stubSvc.setOwner(foreignRun, OTHER_ORG);

    const res = await get(foreignRun).expect(403);
    expect(res.headers['retry-after']).toBeUndefined();
  });

  it('positive control: an own-org run is admitted and the stream opens', async () => {
    const ownRun = randomUUID();
    stubSvc.setOwner(ownRun, ORG);

    const client = await openSse(booted.port, streamRoute(ORG, ownRun), token);
    try {
      expect(client.statusCode).toBe(200);
      expect(client.headers['content-type']).toContain('text/event-stream');
      await client.waitForFrame('the connect-time retry hint', (f) => f.startsWith('retry:'), 10_000);
    } finally {
      client.close();
    }
    await waitUntil('the per-org live-connection slot to be released', async () => (await redis.zcard(`sse:live:${ORG}`)) === 0, 30_000, 100);
  });
});
