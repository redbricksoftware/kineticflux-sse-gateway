import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import { RedisContainer, type StartedRedisContainer } from '@testcontainers/redis';
import { ChaosTcpProxy } from './support/chaosProxy.js';
import { openSse, waitUntil, type SseClient } from './support/sseClient.js';
import { startStubSvc, type StubSvc } from './support/stubSvc.js';
import { bootGateway, signAccessToken, streamRoute, type BootedGateway } from './support/bootGateway.js';

/**
 * RES-X-7 scenario 2 — **Redis dies underneath a LIVE SSE client** (RES-SSE-3b).
 *
 * The behavior being pinned: before RES-SSE-3, a Redis outage was completely
 * invisible to a connected browser. The 15s heartbeat kept ticking off a
 * Redis-independent interval timer, so the stream LOOKED healthy while every
 * real run event silently vanished (audit §1). The gateway now broadcasts
 * `gateway-degraded` when the subscriber enters `reconnecting` and
 * `gateway-recovered` when it returns to `ready`.
 *
 * The load-bearing assertion is the LAST one, not the frames. A `gateway-recovered`
 * frame only proves the ioredis client reconnected — it says nothing about whether
 * the CHANNEL SUBSCRIPTION survived. A gateway that reconnected but lost its
 * subscriptions would emit an identical, entirely reassuring frame while the
 * client silently received nothing ever again. So this spec additionally:
 *   1. confirms server-side, via `PUBSUB NUMSUB`, that Redis sees a subscriber on
 *      `kf:run:<runId>` again after recovery (ioredis `autoResubscribe`), and
 *   2. PUBLISHes a fresh event after recovery and asserts the frame arrives at the
 *      SAME still-open client connection.
 *
 * Fault injection: an in-process TCP chaos proxy (see chaosProxy.ts) sits between
 * the gateway and the real Redis container. `down()` destroys every live socket and
 * refuses new connects — the wire-level signature of the Redis process dying — while
 * the container itself keeps running, so the publisher (connected DIRECTLY to the
 * container, bypassing the proxy) can still drive the backend and the gateway's
 * configured URL is unchanged across the outage.
 */
describe('CHAOS: Redis dies with a live SSE client (RES-X-7 / RES-SSE-3b)', () => {
  jest.setTimeout(240_000);

  const ORG = '11111111-1111-4111-8111-111111111111';
  const RUN = randomUUID();
  const CHANNEL = `kf:run:${RUN}`;

  let container: StartedRedisContainer;
  let proxy: ChaosTcpProxy;
  let publisher: Redis;
  let stubSvc: StubSvc;
  let booted: BootedGateway;
  let client: SseClient;
  let token: string;

  const subscriberCount = async (): Promise<number> => {
    const res = (await publisher.pubsub('NUMSUB', CHANNEL)) as [string, number];
    return Number(res[1] ?? 0);
  };

  beforeAll(async () => {
    container = await new RedisContainer('redis:7-alpine').start();
    const host = container.getHost();
    const port = container.getMappedPort(6379);

    // Publisher talks DIRECTLY to the container — it stands in for svc's
    // streamToPubSubBridge and must stay reachable while the gateway is partitioned.
    publisher = new Redis({ host, port, maxRetriesPerRequest: 3 });
    proxy = await ChaosTcpProxy.start(host, port);
    stubSvc = await startStubSvc();
    stubSvc.setOwner(RUN, ORG);

    process.env.STREAM_REDIS_URL = proxy.redisUrl;
    delete process.env.REDIS_URL;
    process.env.SVC_INTERNAL_URL = stubSvc.origin;
    process.env.SVC_INTERNAL_TOKEN = 'chaos-internal-token';
    process.env.SSE_REDIS_COMMAND_TIMEOUT_MS = '2000';
    // Short enough that a heartbeat tick lands inside the outage window — the
    // "stream still looks alive" behavior the gateway-degraded frame exists to
    // compensate for.
    process.env.SSE_HEARTBEAT_MS = '1000';

    booted = await bootGateway();
    token = await signAccessToken(ORG);
  });

  afterAll(async () => {
    try {
      client?.close();
      // Restore connectivity before app.close(): RedisLifecycle issues QUIT on
      // both clients and the subscriber (maxRetriesPerRequest: null) would
      // otherwise pend on a dead connection.
      await proxy?.up().catch(() => undefined);
      if (booted) await Promise.race([booted.close(), new Promise<void>((r) => setTimeout(r, 15_000))]);
    } finally {
      await stubSvc?.close().catch(() => undefined);
      publisher?.disconnect();
      await proxy?.close().catch(() => undefined);
      await container?.stop().catch(() => undefined);
    }
  });

  it('baseline: opens a live stream and delivers a published run event', async () => {
    client = await openSse(booted.port, streamRoute(ORG, RUN), token);
    expect(client.statusCode).toBe(200);
    expect(client.headers['content-type']).toContain('text/event-stream');

    // Headers flush BEFORE the Redis SUBSCRIBE completes (sseFanout.service.ts),
    // so confirm the subscription server-side before publishing.
    await waitUntil('gateway to SUBSCRIBE to the run channel', async () => (await subscriberCount()) >= 1, 20_000, 100);

    await publisher.publish(CHANNEL, JSON.stringify({ type: 'vertex-started', runId: RUN, vertexId: 'pre-outage-marker' }));
    const frame = await client.waitForFrame('the pre-outage run event', (f) => f.includes('pre-outage-marker'), 20_000);
    expect(frame).toContain('event: vertex-started');
  });

  it('Redis going down pushes gateway-degraded to the already-connected client', async () => {
    await proxy.down();

    const frame = await client.waitForEvent('gateway-degraded', 60_000);
    expect(frame).toContain('redis-reconnecting');
    // The outage must NOT kill the stream — the whole point of the frame is to
    // tell a still-connected client that it is now blind.
    expect(client.ended).toBe(false);
    // And Redis really is gone from the gateway's point of view.
    await expect(subscriberCount()).resolves.toBe(0);
  });

  it('Redis coming back pushes gateway-recovered to the SAME client', async () => {
    await proxy.up();

    await client.waitForEvent('gateway-recovered', 90_000);
    expect(client.ended).toBe(false);
  });

  // ── The load-bearing assertion ────────────────────────────────────────────────
  // Without this, the spec would pass on a DEAD subscription: `gateway-recovered`
  // fires off the ioredis 'ready' event alone, which a client that reconnected but
  // dropped every channel subscription would also emit.
  it('the resubscribe is REAL: a publish AFTER recovery reaches the same still-open client', async () => {
    // Server-side proof that the channel subscription was actually restored
    // (ioredis autoResubscribe), not merely that the socket came back.
    await waitUntil('Redis to report a subscriber on the run channel again', async () => (await subscriberCount()) >= 1, 60_000, 200);

    await publisher.publish(CHANNEL, JSON.stringify({ type: 'vertex-started', runId: RUN, vertexId: 'post-recovery-marker' }));
    const frame = await client.waitForFrame('the POST-RECOVERY run event', (f) => f.includes('post-recovery-marker'), 30_000);
    expect(frame).toContain('event: vertex-started');

    // Same connection throughout — the post-recovery frame arrived on the
    // original stream, not on a reconnected one.
    expect(client.frames.some((f) => f.includes('pre-outage-marker'))).toBe(true);
    expect(client.frames.some((f) => f.startsWith('event: gateway-degraded\n'))).toBe(true);
    expect(client.frames.some((f) => f.startsWith('event: gateway-recovered\n'))).toBe(true);
  });

  it('the post-outage stream still terminates correctly on run-finished and releases the org slot', async () => {
    await publisher.publish(CHANNEL, JSON.stringify({ type: 'run-finished', runId: RUN }));
    await waitUntil('the stream to close after run-finished', () => client.ended, 30_000, 100);
    await waitUntil('the per-org live-connection slot to be released', async () => (await publisher.zcard(`sse:live:${ORG}`)) === 0, 30_000, 100);
  });

  it('logged the outage: an ioredis reconnect WARN is on the record', () => {
    const warns = booted.logger.calls.filter((c) => c.level === 'warn').map((c) => c.message);
    expect(warns.some((m) => m.includes('reconnecting'))).toBe(true);
  });
});
