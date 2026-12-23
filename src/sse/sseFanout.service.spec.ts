import { Test, TestingModule } from '@nestjs/testing';
import { EventEmitter } from 'node:events';
import type { Response } from 'express';
import { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { SseFanoutService } from './sseFanout.service.js';
import { OrgSlotAccountingService, type AdmitResult } from './orgSlotAccounting.service.js';
import { SUBSCRIBER_REDIS } from '../redis/tokens.js';
import { runEventsChannel, RUN_EVENTS_CHANNEL_PREFIX, RUN_FINISHED_EVENT_TYPE } from '../constants.js';

/** Mock Express Response capturing written SSE frames + emitting lifecycle events. */
interface MockRes {
  statusCode: number;
  writableEnded: boolean;
  /** Mirrors ServerResponse.destroyed — true once the underlying socket is gone. */
  destroyed: boolean;
  setHeader: jest.Mock;
  flushHeaders: jest.Mock;
  write: jest.Mock;
  end: jest.Mock;
  /** Bytes that the client has not taken yet. */
  writableLength: number;
  destroy: jest.Mock;
  on: (event: string, cb: (...args: unknown[]) => void) => EventEmitter;
  once: (event: string, cb: (...args: unknown[]) => void) => EventEmitter;
  emit: (event: string, ...args: unknown[]) => boolean;
  /** Test-only accessor for the SSE frames written to the stream. */
  _written: string[];
  /** Test-only: queue the boolean res.write() should return for the NEXT call
   * (FIFO), simulating backpressure, WITHOUT bypassing the base implementation
   * (unlike jest's mockReturnValueOnce, which would skip recording the frame
   * into `_written` — the write still genuinely happens even when it reports
   * backpressure; only the drain callback is deferred). */
  _queueWriteReturn: (ok: boolean) => void;
}

function makeRes(): MockRes {
  const written: string[] = [];
  const emitter = new EventEmitter();
  const writeReturns: boolean[] = [];
  const obj: MockRes = {
    statusCode: 200,
    writableEnded: false,
    destroyed: false,
    setHeader: jest.fn(),
    flushHeaders: jest.fn(),
    write: jest.fn((chunk: string) => {
      written.push(chunk);
      return writeReturns.length > 0 ? writeReturns.shift()! : true; // default: no backpressure
    }),
    end: jest.fn(() => {
      obj.writableEnded = true;
      // SSE-BUG-001: a real (non-mocked) ServerResponse emits 'close' after
      // end() — the double-decrement regression this mock previously masked
      // (sseFanout.service.spec.ts's old `.end` never emitted 'close') only
      // surfaces once this mock behaves the same way.
      emitter.emit('close');
    }),
    writableLength: 0,
    destroy: jest.fn(() => {
      obj.destroyed = true;
      emitter.emit('close');
    }),
    on: (event: string, cb: (...args: unknown[]) => void) => emitter.on(event, cb),
    once: (event: string, cb: (...args: unknown[]) => void) => emitter.once(event, cb),
    emit: (event: string, ...args: unknown[]) => emitter.emit(event, ...args),
    _written: written,
    _queueWriteReturn: (ok: boolean) => writeReturns.push(ok),
  };
  return obj;
}

/** Mock subscriber Redis: pub/sub surface the service touches + a test-only emit. */
interface MockRedis {
  subscribe: jest.Mock;
  unsubscribe: jest.Mock;
  on: (event: string, cb: (...args: unknown[]) => void) => EventEmitter;
  /** Test-only: drive the 'message' handler the service registers. */
  emit: (event: string, ...args: unknown[]) => boolean;
  /** Test-only: inspect listener count for SSE-2 assertion. */
  listenerCount: (event: string) => number;
  /** Test-only: does the SERVER still hold a SUBSCRIBE for this channel? Models the
   * real server-side channel set, so a test can assert Redis-side subscription state
   * independently of the service's own `subscribedChannels` bookkeeping. */
  isSubscribed: (channel: string) => boolean;
}

function makeRedis(): MockRedis {
  const emitter = new EventEmitter();
  emitter.setMaxListeners(100); // avoid false MaxListeners warnings in tests
  const live = new Set<string>();
  return {
    subscribe: jest.fn((channel: string) => {
      live.add(channel);
      return Promise.resolve();
    }),
    unsubscribe: jest.fn((channel: string) => {
      live.delete(channel);
      return Promise.resolve();
    }),
    on: (event: string, cb: (...args: unknown[]) => void) => emitter.on(event, cb),
    emit: (event: string, ...args: unknown[]) => emitter.emit(event, ...args),
    listenerCount: (event: string) => emitter.listenerCount(event),
    isSubscribed: (channel: string) => live.has(channel),
  };
}

/** Mock of OrgSlotAccountingService's public surface (SSE-PERF-001). Its own
 * Redis-command orchestration/self-healing logic is covered by
 * orgSlotAccounting.service.spec.ts — here we only need to verify SseFanoutService
 * calls admit/touch/release with the right args at the right times. */
interface MockSlots {
  admit: jest.Mock<Promise<AdmitResult>, [orgId: string, connId: string]>;
  touch: jest.Mock<Promise<void>, [orgId: string, connId: string]>;
  release: jest.Mock<Promise<void>, [orgId: string, connId: string]>;
}

function makeSlots(overrides?: Partial<MockSlots>): MockSlots {
  return {
    admit: jest.fn<Promise<AdmitResult>, [orgId: string, connId: string]>().mockResolvedValue({ admitted: true, count: 1 }),
    touch: jest.fn<Promise<void>, [orgId: string, connId: string]>().mockResolvedValue(undefined),
    release: jest.fn<Promise<void>, [orgId: string, connId: string]>().mockResolvedValue(undefined),
    ...overrides,
  };
}

interface BuiltService {
  service: SseFanoutService;
  subscriber: MockRedis;
  slots: MockSlots;
  logger: KFLoggerMock;
}

async function buildService(overrides?: { subscriber?: MockRedis; slots?: MockSlots; logger?: KFLoggerMock }): Promise<BuiltService> {
  const subscriber = overrides?.subscriber ?? makeRedis();
  const slots = overrides?.slots ?? makeSlots();
  const logger = overrides?.logger ?? new KFLoggerMock();
  const module: TestingModule = await Test.createTestingModule({
    providers: [SseFanoutService, { provide: SUBSCRIBER_REDIS, useValue: subscriber }, { provide: OrgSlotAccountingService, useValue: slots }, { provide: KFLogger, useValue: logger }],
  }).compile();
  const service = module.get(SseFanoutService);
  service.onModuleInit(); // register the single dispatcher
  return { service, subscriber, slots, logger };
}

/** Pass a MockRes to the service, which expects an Express Response. */
const asResponse = (res: MockRes): Response => res as unknown as Response;

/** Flush microtasks so the awaited multi().exec() / subscribe complete and writers register. */
function flush(depth = 5): Promise<void> {
  let p = Promise.resolve();
  for (let i = 0; i < depth; i++) p = p.then(() => Promise.resolve());
  return p;
}

/** Pull the connId SseFanoutService generated for a given admit() call. */
function connIdFromCall(slots: MockSlots, callIndex = 0): string {
  const call = slots.admit.mock.calls[callIndex] as [string, string] | undefined;
  if (!call) throw new Error(`slots.admit was not called at index ${callIndex}`);
  return call[1];
}

/** `expiresAtMs` of a token that outlives every test. */
const NEVER = Infinity;

describe('SseFanoutService', () => {
  let service: SseFanoutService;
  let redis: MockRedis;
  let slots: MockSlots;

  beforeEach(async () => {
    const built = await buildService();
    service = built.service;
    redis = built.subscriber;
    slots = built.slots;
  });

  it('subscribes to the correct channel and writes SSE frames for incoming messages', async () => {
    const res = makeRes();
    void service.subscribe('run-123', 'org-abc', asResponse(res), NEVER);
    await flush();

    redis.emit('message', 'kf:run:run-123', JSON.stringify({ type: 'vertex-started', runId: 'run-123', vertexId: 'v1' }));
    await flush();

    expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-123');
    expect(res.setHeader).toHaveBeenCalledWith('Content-Type', 'text/event-stream');
    expect(res.flushHeaders).toHaveBeenCalled();
    expect(res._written.some((f: string) => f.includes('event: vertex-started'))).toBe(true);
    expect(res._written.some((f: string) => f.includes('"runId":"run-123"'))).toBe(true);
  });

  it('admits via OrgSlotAccountingService with a unique per-connection id (SSE-PERF-001)', async () => {
    const res = makeRes();
    await service.subscribe('run-po', 'org-abc', asResponse(res), NEVER);

    expect(slots.admit).toHaveBeenCalledTimes(1);
    expect(slots.admit).toHaveBeenCalledWith('org-abc', expect.any(String));
  });

  it('subscribes to the channel derived from the shared prefix (MEDIUM-4)', async () => {
    const res = makeRes();
    const runId = 'run-xyz';
    void service.subscribe(runId, 'org-abc', asResponse(res), NEVER);
    await flush();
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ type: 'run-finished', runId }));
    await flush();
    expect(redis.subscribe).toHaveBeenCalledWith(runEventsChannel(runId));
    expect(runEventsChannel(runId)).toBe(`${RUN_EVENTS_CHANNEL_PREFIX}${runId}`);
  });

  it('strips CR/LF from the event type before writing the SSE frame (MEDIUM-5)', async () => {
    const res = makeRes();
    const runId = 'run-evil';
    void service.subscribe(runId, 'org-abc', asResponse(res), NEVER);
    await flush();

    const evil = JSON.stringify({ type: 'run-finished\ndata: injected', runId });
    redis.emit('message', runEventsChannel(runId), evil);
    await flush();

    const frame = res._written.join('');
    expect(frame).toContain('event: run-finisheddata: injected');
    expect(frame).not.toMatch(/event: run-finished\ndata: injected/);
  });

  it('re-encodes a lone CR in the payload as a data-line boundary (SSE-SEC-008)', async () => {
    const res = makeRes();
    const runId = 'run-cr';
    void service.subscribe(runId, 'org-abc', asResponse(res), NEVER);
    await flush();

    // A non-conforming publisher emits a raw CR as JSON inter-token whitespace:
    // it still JSON.parses, but the lone CR must not survive into the SSE data
    // line (EventSource treats a bare CR as a line terminator → field injection).
    const rawWithCr = `{"type":"vertex-started",\r"runId":"${runId}"}`;
    redis.emit('message', runEventsChannel(runId), rawWithCr);
    await flush();

    const frame = res._written.join('');
    expect(frame).toContain('event: vertex-started');
    // The bare CR was re-encoded to a `\ndata: ` boundary — none survives.
    expect(frame).not.toContain('\r');
  });

  // ── SSE-GW-9: undefined/non-string type fallback ─────────────────────────────
  it('SSE-GW-9: missing/non-string type produces event: message (not event: undefined/null/123)', async () => {
    const res = makeRes();
    const runId = 'run-undef-type';
    void service.subscribe(runId, 'org-abc', asResponse(res), NEVER);
    await flush();

    // No type field — should produce `event: message`
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ runId }));
    await flush();
    expect(res._written.some((f) => f.startsWith('event: message\n'))).toBe(true);
    expect(res._written.every((f) => !f.startsWith('event: undefined'))).toBe(true);

    // null type — should also produce `event: message`
    const beforeNull = res._written.length;
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ type: null, runId }));
    await flush();
    const newFramesNull = res._written.slice(beforeNull);
    expect(newFramesNull.every((f) => !f.startsWith('event: null'))).toBe(true);
    expect(newFramesNull.some((f) => f.startsWith('event: message\n'))).toBe(true);

    // numeric type — should also produce `event: message`
    const beforeNum = res._written.length;
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ type: 123, runId }));
    await flush();
    const newFramesNum = res._written.slice(beforeNum);
    expect(newFramesNum.every((f) => !f.startsWith('event: 123'))).toBe(true);
    expect(newFramesNum.some((f) => f.startsWith('event: message\n'))).toBe(true);
  });

  // ── SSE-GW-3: parse-once per dispatch ────────────────────────────────────────
  it('SSE-GW-3: JSON.parse is called once per published message even with multiple viewers', async () => {
    const parseSpy = jest.spyOn(JSON, 'parse');

    const resA = makeRes();
    const resB = makeRes();
    const resC = makeRes();
    void service.subscribe('run-po', 'org-abc', asResponse(resA), NEVER);
    await flush();
    void service.subscribe('run-po', 'org-abc', asResponse(resB), NEVER);
    await flush();
    void service.subscribe('run-po', 'org-abc', asResponse(resC), NEVER);
    await flush();

    parseSpy.mockClear(); // reset after subscribe setup

    redis.emit('message', runEventsChannel('run-po'), JSON.stringify({ type: 'vertex-started', runId: 'run-po' }));
    await flush();

    // All three viewers received the frame.
    expect(resA._written.some((f) => f.includes('vertex-started'))).toBe(true);
    expect(resB._written.some((f) => f.includes('vertex-started'))).toBe(true);
    expect(resC._written.some((f) => f.includes('vertex-started'))).toBe(true);

    // JSON.parse was called exactly once for the one published message.
    const parseCalls = parseSpy.mock.calls.filter(([arg]) => typeof arg === 'string' && arg.includes('vertex-started'));
    expect(parseCalls).toHaveLength(1);

    parseSpy.mockRestore();
  });

  it('unsubscribes and ends response on run-finished event', async () => {
    const res = makeRes();
    void service.subscribe('run-456', 'org-abc', asResponse(res), NEVER);
    await flush();

    redis.emit('message', 'kf:run:run-456', JSON.stringify({ type: 'run-finished', runId: 'run-456' }));
    await flush(); // drain async cleanup (unsubscribe + release + end)

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-456');
    expect(res.end).toHaveBeenCalled();
  });

  // ── ssefanoutser-1-1: proactive cleanup keys on the shared-sourced sentinel ──
  // Emit a message whose type is the shared-dto-sourced RUN_FINISHED_EVENT_TYPE (not a
  // restated literal). The dispatcher's isFinished must fire for this exact value, so a
  // rename that flowed through the shared constant keeps proactive cleanup working; a
  // regression that hardcoded a different string would fail this test.
  it('ssefanoutser-1-1: a message typed as the shared-sourced RUN_FINISHED_EVENT_TYPE triggers proactive cleanup', async () => {
    const res = makeRes();
    void service.subscribe('run-sentinel', 'org-abc', asResponse(res), NEVER);
    await flush();

    redis.emit('message', runEventsChannel('run-sentinel'), JSON.stringify({ type: RUN_FINISHED_EVENT_TYPE, runId: 'run-sentinel' }));
    await flush(); // drain async cleanup (unsubscribe + release + end)

    expect(RUN_FINISHED_EVENT_TYPE).toBe('run-finished'); // the canonical terminal discriminant
    expect(redis.unsubscribe).toHaveBeenCalledWith(runEventsChannel('run-sentinel'));
    expect(res.end).toHaveBeenCalled();
    expect(slots.release).toHaveBeenCalledWith('org-abc', connIdFromCall(slots));
  });

  it('429s over limit when OrgSlotAccountingService denies admission (SSE-PERF-001 integration point)', async () => {
    process.env.SSE_PER_ORG_LIMIT = '50';
    const deniedSlots = makeSlots({ admit: jest.fn().mockResolvedValue({ admitted: false, count: 50 }) });
    const { service: svc2 } = await buildService({ slots: deniedSlots });

    const res = makeRes();
    await svc2.subscribe('r1', 'o1', asResponse(res), NEVER);

    expect(deniedSlots.admit).toHaveBeenCalledWith('o1', expect.any(String));
    expect(res.statusCode).toBe(429);
    expect(res.end).toHaveBeenCalledWith(JSON.stringify({ error: 'too_many_streams', limit: 50 }));

    delete process.env.SSE_PER_ORG_LIMIT;
  });

  // ── ssefanoutser-1-3 / ssefanoutser-1-1: 429 body reports admit()'s enforced count ──
  // OrgSlotAccountingService.admit() OWNS the per-org limit read and returns the enforced
  // `count`; the 429 body must report THAT, never a second copy in SseFanoutService. The
  // service's own dead `perOrgLimit` field was removed in ssefanoutser-1-1, so there is no
  // longer any local copy that could diverge — this test pins that admit()'s count wins even
  // when the ambient SSE_PER_ORG_LIMIT (50) differs from what admit() enforced (77).
  it('ssefanoutser-1-3: the too_many_streams 429 body reports admit()-enforced count, not any local env copy', async () => {
    process.env.SSE_PER_ORG_LIMIT = '50'; // ambient env differs from admit()'s enforced count below
    const deniedSlots = makeSlots({ admit: jest.fn().mockResolvedValue({ admitted: false, count: 77 }) });
    const { service: svc } = await buildService({ slots: deniedSlots });

    const res = makeRes();
    await svc.subscribe('r1', 'o1', asResponse(res), NEVER);

    expect(res.statusCode).toBe(429);
    // Reports 77 (admit()'s enforced count) — NOT 50 (the ambient SSE_PER_ORG_LIMIT).
    expect(res.end).toHaveBeenCalledWith(JSON.stringify({ error: 'too_many_streams', limit: 77 }));

    delete process.env.SSE_PER_ORG_LIMIT;
  });

  it('admits the connection when OrgSlotAccountingService fails open (count: -1)', async () => {
    const failOpenSlots = makeSlots({ admit: jest.fn().mockResolvedValue({ admitted: true, count: -1 }) });
    const { service: svc3 } = await buildService({ slots: failOpenSlots });

    const res = makeRes();
    await svc3.subscribe('run-gw8', 'org-gw8', asResponse(res), NEVER);
    await flush();

    expect(res.statusCode).toBe(200);
    expect(res.end).not.toHaveBeenCalled(); // not ended (still open)
  });

  it('cleans up on client disconnect (res close event) and releases the slot with the SAME connId used to admit', async () => {
    const res = makeRes();
    await service.subscribe('run-789', 'org-abc', asResponse(res), NEVER);
    await flush();
    const connId = connIdFromCall(slots);

    res.emit('close');
    await flush(); // drain async cleanup (unsubscribe + release + end)

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-789');
    expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
  });

  it('filters messages from other channels (wrong ch argument)', async () => {
    const res = makeRes();
    void service.subscribe('run-aaa', 'org-abc', asResponse(res), NEVER);
    await flush();

    redis.emit('message', 'kf:run:run-OTHER', JSON.stringify({ type: 'vertex-started', runId: 'run-OTHER' }));
    redis.emit('message', 'kf:run:run-aaa', JSON.stringify({ type: 'run-finished', runId: 'run-aaa' }));
    await flush(); // drain async cleanup

    const writtenFrames = res._written;
    expect(writtenFrames.every((f: string) => !f.includes('run-OTHER'))).toBe(true);
    expect(writtenFrames.some((f: string) => f.includes('run-finished'))).toBe(true);
  });

  it('does not double-cleanup on concurrent close and run-finished', async () => {
    const res = makeRes();
    void service.subscribe('run-dc', 'org-abc', asResponse(res), NEVER);
    await flush();

    redis.emit('message', 'kf:run:run-dc', JSON.stringify({ type: 'run-finished', runId: 'run-dc' }));
    res.emit('close');
    await flush(); // drain both concurrent async cleanups

    expect(redis.unsubscribe).toHaveBeenCalledTimes(1);
    expect(slots.release).toHaveBeenCalledTimes(1);
  });

  it('logs unparseable messages via KFLogger with channel + length only (LOW-3)', async () => {
    const { service: svc3, subscriber: sub3, logger } = await buildService();
    const res = makeRes();
    void svc3.subscribe('run-bad', 'org-abc', asResponse(res), NEVER);
    await flush();

    sub3.emit('message', 'kf:run:run-bad', 'not-json{');
    // resolve via a follow-up valid run-finished
    sub3.emit('message', 'kf:run:run-bad', JSON.stringify({ type: 'run-finished', runId: 'run-bad' }));
    await flush();

    expect(logger.calls).toContainEqual(
      expect.objectContaining({
        level: 'warn',
        message: 'Unparseable SSE message (dispatcher)',
        meta: expect.objectContaining({
          channel: 'kf:run:run-bad',
          byteLength: 'not-json{'.length,
        }) as unknown,
      }),
    );
    // raw body never logged
    const warns = logger.calls.filter((c) => c.level === 'warn');
    expect(JSON.stringify(warns)).not.toContain('not-json{');
  });

  // ── ssefanoutser-1-3: byteLength logs the TRUE UTF-8 byte size, not UTF-16 code units ──
  // The unparseable-message warn logs `byteLength`. `message` is a string, so `.length`
  // counts UTF-16 code units and UNDER-reports any multi-byte payload; the fix logs
  // Buffer.byteLength(message). Mutation-proof: this payload's byte size (12) differs from
  // its code-unit length (10), so reverting to `message.length` fails this assertion.
  it('ssefanoutser-1-3: byteLength reports UTF-8 bytes (Buffer.byteLength), not string .length, for a multi-byte payload', async () => {
    const { service: svc, subscriber: sub, logger } = await buildService();
    const res = makeRes();
    void svc.subscribe('run-mb', 'org-abc', asResponse(res), NEVER);
    await flush();

    // Unparseable AND multi-byte: the euro sign is 1 UTF-16 code unit but 3 UTF-8 bytes.
    const payload = 'not-json€{';
    expect(payload.length).toBe(10); // code units (what the buggy `.length` would have logged)
    expect(Buffer.byteLength(payload)).toBe(12); // true bytes — differs, so it discriminates the fix

    sub.emit('message', 'kf:run:run-mb', payload);
    // resolve via a follow-up valid run-finished
    sub.emit('message', 'kf:run:run-mb', JSON.stringify({ type: 'run-finished', runId: 'run-mb' }));
    await flush();

    expect(logger.calls).toContainEqual(
      expect.objectContaining({
        level: 'warn',
        message: 'Unparseable SSE message (dispatcher)',
        meta: expect.objectContaining({
          channel: 'kf:run:run-mb',
          byteLength: Buffer.byteLength(payload), // 12 (bytes) — NOT payload.length (10 code units)
        }) as unknown,
      }),
    );
    // still size-not-content: the raw payload never appears in the log
    const warns = logger.calls.filter((c) => c.level === 'warn');
    expect(JSON.stringify(warns)).not.toContain('not-json');
  });

  // ── SSE-1: multi-viewer regression ───────────────────────────────────────────
  it('SSE-1: first client disconnect does NOT unsubscribe the channel while a second client is still active', async () => {
    const resA = makeRes();
    const resB = makeRes();

    // Both subscribe to the same runId on the same service instance.
    void service.subscribe('run-mv', 'org-abc', asResponse(resA), NEVER);
    await flush();
    void service.subscribe('run-mv', 'org-abc', asResponse(resB), NEVER);
    await flush();

    // SUBSCRIBE should have been called exactly ONCE (second call reuses the channel).
    expect(redis.subscribe).toHaveBeenCalledTimes(1);
    expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-mv');

    // Each viewer gets its own connection id.
    const connA = connIdFromCall(slots, 0);
    const connB = connIdFromCall(slots, 1);
    expect(connA).not.toBe(connB);

    // First client disconnects.
    resA.emit('close');
    await flush(); // drain async cleanup for resA

    // Channel is still in use by resB — MUST NOT unsubscribe yet.
    expect(redis.unsubscribe).not.toHaveBeenCalled();
    expect(slots.release).toHaveBeenCalledWith('org-abc', connA);
    expect(slots.release).not.toHaveBeenCalledWith('org-abc', connB);

    // A message must still reach resB.
    redis.emit('message', 'kf:run:run-mv', JSON.stringify({ type: 'vertex-started', runId: 'run-mv' }));
    await flush();
    expect(resB._written.some((f) => f.includes('vertex-started'))).toBe(true);

    // Second client disconnects → now unsubscribe.
    resB.emit('close');
    await flush(); // drain async cleanup for resB
    expect(redis.unsubscribe).toHaveBeenCalledTimes(1);
    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-mv');
    expect(slots.release).toHaveBeenCalledWith('org-abc', connB);
  });

  // ── SSE-2: single listener ────────────────────────────────────────────────────
  it('SSE-2: exactly ONE "message" listener is registered on the subscriber regardless of subscribe count', async () => {
    // One listener was registered by onModuleInit() in buildService().
    expect(redis.listenerCount('message')).toBe(1);

    // Opening several more subscriptions must NOT add more listeners.
    void service.subscribe('run-s1', 'org-x', asResponse(makeRes()), NEVER);
    void service.subscribe('run-s2', 'org-x', asResponse(makeRes()), NEVER);
    void service.subscribe('run-s3', 'org-x', asResponse(makeRes()), NEVER);
    await flush();

    expect(redis.listenerCount('message')).toBe(1);
  });

  // ── SSE-GW-1: close registered before subscribe await ────────────────────────
  it('SSE-GW-1: cleanup runs and the slot is released exactly once when client disconnects during await subscribe', async () => {
    // Make subscribe pend until we fire the close event mid-await.
    let resolveSubscribe!: () => void;
    redis.subscribe.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSubscribe = resolve;
        }),
    );

    const res = makeRes();
    // Start subscribe — it will block on the pending subscribe promise.
    const subscribePromise = service.subscribe('run-gw1', 'org-abc', asResponse(res), NEVER);

    // Drain the microtasks up to (but not including) the subscribe resolution.
    await Promise.resolve();

    // Client disconnects while subscribe is still awaiting.
    res.emit('close');

    // Let cleanup's release (and any other microtasks) settle.
    await flush();

    // Now allow subscribe to complete — cleanup should NOT double-release.
    resolveSubscribe();
    await subscribePromise;
    await flush();

    const connId = connIdFromCall(slots);
    // Slot must be released exactly once (no double-release).
    expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
    expect(slots.release).toHaveBeenCalledTimes(1);
  });

  // sse-gateway-02-F3 / sse-gateway-01-F1: The heartbeat setInterval must NOT be
  // created when the client disconnects during the first-writer subscribe await.
  it('sse-gateway-02-F3: does NOT create a heartbeat interval when client disconnects during await subscribe', async () => {
    jest.useFakeTimers();
    try {
      const setIntervalSpy = jest.spyOn(global, 'setInterval');

      let resolveSubscribe!: () => void;
      const { service: svc, subscriber: sub, slots: svcSlots } = await buildService();
      sub.subscribe.mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            resolveSubscribe = resolve;
          }),
      );

      const res = makeRes();
      const subscribePromise = svc.subscribe('run-leak', 'org-abc', asResponse(res), NEVER);

      // Drain microtasks up to (but not including) the subscribe resolution.
      await Promise.resolve();

      // Client disconnects while subscribe is still awaiting.
      res.emit('close');
      await flush();

      // Count setInterval calls BEFORE resolving subscribe.
      const callsBefore = setIntervalSpy.mock.calls.length;

      // Allow subscribe to complete (triggers the `if (cleaned) return;` guard).
      resolveSubscribe();
      await subscribePromise;
      await flush();

      // No new setInterval call should have been made after the close.
      expect(setIntervalSpy.mock.calls.length).toBe(callsBefore);
      // Cleanup released the slot.
      expect(svcSlots.release).toHaveBeenCalledWith('org-abc', connIdFromCall(svcSlots));

      setIntervalSpy.mockRestore();
    } finally {
      jest.useRealTimers();
    }
  });

  // ── subscribe-failure rollback (SSE-BUG-001 / SSE-SEC-003) ───────────────────
  describe('subscribe-failure rollback releases the slot exactly once', () => {
    it('rolls back the slot + channel and ends the response when the first-writer SUBSCRIBE rejects', async () => {
      redis.subscribe.mockRejectedValueOnce(new Error('redis down'));

      const res = makeRes();
      // Must resolve (not throw) even though subscribe rejected.
      await expect(service.subscribe('run-fail', 'org-abc', asResponse(res), NEVER)).resolves.toBeUndefined();
      await flush(); // drain the 'close' cascade from res.end() (this is exactly what the old mock masked)

      const connId = connIdFromCall(slots);

      // SSE-BUG-001: released exactly once — NOT twice via a re-entrant
      // cleanup() triggered by res.end()'s 'close' event.
      expect(slots.release).toHaveBeenCalledTimes(1);
      expect(slots.release).toHaveBeenCalledWith('org-abc', connId);

      // Response ended.
      expect(res.end).toHaveBeenCalled();

      // No phantom channel entry left behind: a fresh subscribe to the SAME channel
      // must trigger a brand-new SUBSCRIBE (proving the map entry was removed).
      redis.subscribe.mockResolvedValueOnce(undefined);
      const res2 = makeRes();
      void service.subscribe('run-fail', 'org-abc', asResponse(res2), NEVER);
      await flush();
      expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-fail');
      expect(redis.subscribe).toHaveBeenCalledTimes(2); // first (rejected) + second (fresh)
    });

    it('releases exactly once when the client disconnects during a pending SUBSCRIBE that then rejects (combined race)', async () => {
      let rejectSubscribe!: (err: Error) => void;
      redis.subscribe.mockImplementationOnce(
        () =>
          new Promise<void>((_resolve, reject) => {
            rejectSubscribe = reject;
          }),
      );

      const res = makeRes();
      const subscribePromise = service.subscribe('run-race', 'org-abc', asResponse(res), NEVER);

      await Promise.resolve(); // let subscribe() reach the pending subscriber.subscribe() await

      res.emit('close'); // client disconnects while subscribe is still pending → cleanup() runs, releases once
      await flush();

      rejectSubscribe(new Error('redis down')); // now the pending SUBSCRIBE rejects too
      await subscribePromise; // the internal catch swallows the rejection; must not throw
      await flush();

      const connId = connIdFromCall(slots);
      expect(slots.release).toHaveBeenCalledTimes(1);
      expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
    });
  });

  // ── SSE-BUG-001: fail-fast piggybacked writers on first-writer SUBSCRIBE reject ──
  it('SSE-BUG-001: fail-fasts writers that piggybacked during a first-writer SUBSCRIBE that then rejects', async () => {
    let rejectSubscribe!: (e: Error) => void;
    redis.subscribe.mockImplementationOnce(
      () =>
        new Promise<void>((_res, rej) => {
          rejectSubscribe = rej;
        }),
    );

    const resA = makeRes();
    const resB = makeRes();

    // A becomes the first writer and suspends at `await subscriber.subscribe`.
    const pA = service.subscribe('run-ff', 'org-abc', asResponse(resA), NEVER);
    await Promise.resolve(); // A passes admit(), registers writerA, reaches the pending subscribe

    // B arrives during A's pending subscribe → piggybacks (else-branch), no own subscribe.
    void service.subscribe('run-ff', 'org-abc', asResponse(resB), NEVER);
    await flush(); // B passes admit(), registers, arms its heartbeat/idle → fully live

    expect(redis.subscribe).toHaveBeenCalledTimes(1); // one SUBSCRIBE (B reused the channel)

    rejectSubscribe(new Error('redis down')); // A's subscribe rejects (Redis blip)
    await pA;
    await flush();

    // BOTH connections are torn down (fail-fast), not just A.
    expect(resA.end).toHaveBeenCalled();
    expect(resB.end).toHaveBeenCalled();

    // Both slots released exactly once each — no leak, no double-release.
    const connA = connIdFromCall(slots, 0);
    const connB = connIdFromCall(slots, 1);
    expect(slots.release).toHaveBeenCalledWith('org-abc', connA);
    expect(slots.release).toHaveBeenCalledWith('org-abc', connB);
    expect(slots.release).toHaveBeenCalledTimes(2);

    // No orphan channel: a fresh subscribe issues a brand-new SUBSCRIBE, and the
    // never-subscribed channel was never UNSUBSCRIBE'd.
    redis.subscribe.mockResolvedValueOnce(undefined);
    void service.subscribe('run-ff', 'org-abc', asResponse(makeRes()), NEVER);
    await flush();
    expect(redis.subscribe).toHaveBeenCalledTimes(2);
    expect(redis.unsubscribe).not.toHaveBeenCalled();
  });

  // ── SSE-BUG-002(3): a throwing writer must not abort fan-out for the rest ─────
  it('fail-fasts a co-viewer too when the first viewer left before its SUBSCRIBE failed (sse-gateway-004-02)', async () => {
    let rejectSubscribe!: (e: Error) => void;
    redis.subscribe.mockImplementationOnce(() => new Promise<void>((_res, rej) => (rejectSubscribe = rej)));
    const [resA, resB] = [makeRes(), makeRes()];
    const pA = service.subscribe('run-left', 'org-abc', asResponse(resA), NEVER);
    await Promise.resolve();
    void service.subscribe('run-left', 'org-abc', asResponse(resB), NEVER);
    await flush();
    resA.emit('close');
    await flush();

    rejectSubscribe(new Error('redis down'));
    await pA;
    await flush();

    expect(resB.end).toHaveBeenCalled();
    expect(slots.release).toHaveBeenCalledTimes(2);
    // Whoever comes next subscribes anew.
    void service.subscribe('run-left', 'org-abc', asResponse(makeRes()), NEVER);
    await flush();
    expect(redis.subscribe).toHaveBeenCalledTimes(2);
  });

  it('leaves the channel of later viewers alone when an old SUBSCRIBE fails that nobody waits for (sse-gateway-004-02)', async () => {
    let rejectSubscribe!: (e: Error) => void;
    redis.subscribe.mockImplementationOnce(() => new Promise<void>((_res, rej) => (rejectSubscribe = rej)));
    const [resA, resB] = [makeRes(), makeRes()];
    const pA = service.subscribe('run-again', 'org-abc', asResponse(resA), NEVER);
    await Promise.resolve();
    resA.emit('close');
    await flush();
    await service.subscribe('run-again', 'org-abc', asResponse(resB), NEVER);

    rejectSubscribe(new Error('redis down'));
    await pA;
    await flush();

    expect(resB.end).not.toHaveBeenCalled();
    redis.emit('message', 'kf:run:run-again', JSON.stringify({ type: 'vertex-started', runId: 'run-again' }));
    expect(resB._written.some((f) => f.includes('vertex-started'))).toBe(true);
  });

  it('SSE-BUG-002(3): a writer that throws during dispatch does not abort delivery to other writers or throw out of the handler', async () => {
    const resA = makeRes();
    const resB = makeRes();
    void service.subscribe('run-throw', 'org-abc', asResponse(resA), NEVER);
    await flush();
    void service.subscribe('run-throw', 'org-abc', asResponse(resB), NEVER); // same channel, added after A
    await flush();

    // A's next write throws synchronously (a pathological socket).
    resA.write.mockImplementationOnce(() => {
      throw new Error('socket exploded');
    });

    expect(() => redis.emit('message', runEventsChannel('run-throw'), JSON.stringify({ type: 'vertex-started', runId: 'run-throw' }))).not.toThrow();
    await flush();

    // B (dispatched after the throwing A) still received the frame.
    expect(resB._written.some((f) => f.includes('vertex-started'))).toBe(true);
  });

  // ── SSE-BUG-002(1): a subscribe that resolves AFTER teardown is undone ────────
  it('SSE-BUG-002(1): a SUBSCRIBE that resolves after the client disconnected is undone (UNSUBSCRIBE + no orphan channel)', async () => {
    let resolveSubscribe!: () => void;
    redis.subscribe.mockImplementationOnce(
      () =>
        new Promise<void>((r) => {
          resolveSubscribe = r;
        }),
    );
    const res = makeRes();
    const p = service.subscribe('run-late', 'org-abc', asResponse(res), NEVER);
    await Promise.resolve(); // reach the pending subscribe

    res.emit('close'); // client gone → cleanup runs; channel not subscribed yet → no UNSUBSCRIBE here
    await flush();
    expect(redis.unsubscribe).not.toHaveBeenCalled();

    resolveSubscribe(); // subscribe finally succeeds AFTER cleanup
    await p;
    await flush();

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-late'); // late subscribe undone
    redis.subscribe.mockResolvedValueOnce(undefined);
    void service.subscribe('run-late', 'org-abc', asResponse(makeRes()), NEVER);
    await flush();
    expect(redis.subscribe).toHaveBeenCalledTimes(2); // map is clean → fresh SUBSCRIBE
  });

  // The late-resolve undo must be gated on the channel actually being orphaned, NOT
  // merely on THIS connection having cleaned up: a co-viewer may have piggybacked
  // onto the pending subscribe. Tearing the channel down on `cleaned` alone would
  // orphan that live piggybacker (event-dead until its idle reaper).
  it('SSE-BUG-002(1): a first-writer that closes during a pending SUBSCRIBE does NOT orphan a co-viewer that piggybacked (late-resolve keeps the live channel)', async () => {
    let resolveSubscribe!: () => void;
    redis.subscribe.mockImplementationOnce(
      () =>
        new Promise<void>((r) => {
          resolveSubscribe = r;
        }),
    );

    const resA = makeRes();
    const resB = makeRes();

    // A becomes the first writer and suspends at `await subscriber.subscribe`.
    const pA = service.subscribe('run-pig', 'org-abc', asResponse(resA), NEVER);
    await Promise.resolve(); // reach the pending subscribe

    // B piggybacks onto A's pending subscribe (else-branch, no own subscribe).
    void service.subscribe('run-pig', 'org-abc', asResponse(resB), NEVER);
    await flush();
    expect(redis.subscribe).toHaveBeenCalledTimes(1);

    // A disconnects while the subscribe is still pending → A's cleanup runs, but B
    // stays live on the channel (not the last writer, so no UNSUBSCRIBE).
    resA.emit('close');
    await flush();
    expect(resB.end).not.toHaveBeenCalled();
    expect(redis.unsubscribe).not.toHaveBeenCalled();

    // The subscribe finally resolves AFTER A closed. Because B is still live, the
    // channel must stay subscribed (no UNSUBSCRIBE, no map deletion) — B keeps its stream.
    resolveSubscribe();
    await pA;
    await flush();
    expect(redis.unsubscribe).not.toHaveBeenCalled();
    expect(resB.end).not.toHaveBeenCalled();

    // A run event on the channel still reaches B (proves the SUBSCRIBE is live for B).
    redis.emit('message', runEventsChannel('run-pig'), JSON.stringify({ type: 'vertex-started', runId: 'run-pig' }));
    await flush();
    expect(resB._written.some((f) => f.includes('vertex-started'))).toBe(true);

    // When B finally leaves, THEN the channel unsubscribes (the subscription was tracked).
    resB.emit('close');
    await flush();
    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-pig');
  });

  // cleanup() computes `isLast` SYNCHRONOUSLY but acts on it only AFTER awaiting the
  // slot release (a real Redis ZREM round-trip). A fresh viewer that claims the same
  // channel inside that window must NOT have its subscription torn down by the
  // departing connection's stale snapshot.
  it('SSE-BUG-002(1): a channel re-claimed by a fresh first-writer during the departing cleanup() release is NOT unsubscribed', async () => {
    const channel = runEventsChannel('run-reclaim');

    // The FIRST release (the departing viewer's cleanup) parks until we let it go;
    // every later release resolves immediately.
    let finishReleaseA!: () => void;
    const deferredSlots = makeSlots({
      release: jest
        .fn<Promise<void>, [orgId: string, connId: string]>()
        .mockImplementationOnce(
          () =>
            new Promise<void>((resolve) => {
              finishReleaseA = resolve;
            }),
        )
        .mockResolvedValue(undefined),
    });
    const { service: svc, subscriber: sub } = await buildService({ slots: deferredSlots });

    // A is the sole, fully-live viewer of the run.
    const resA = makeRes();
    await svc.subscribe('run-reclaim', 'org-abc', asResponse(resA), NEVER);
    await flush();
    expect(sub.subscribe).toHaveBeenCalledTimes(1);
    expect(sub.isSubscribed(channel)).toBe(true);

    // A disconnects. cleanup() snapshots isLast=true, removes the channel from the
    // map, then BLOCKS on the slot release — the window this test exercises.
    resA.emit('close');
    await flush();
    expect(deferredSlots.release).toHaveBeenCalledTimes(1);
    expect(sub.unsubscribe).not.toHaveBeenCalled(); // still parked on the release

    // C arrives INSIDE that window. The map entry is already gone, so C is elected a
    // fresh first-writer: it issues its own SUBSCRIBE and goes fully live.
    const resC = makeRes();
    void svc.subscribe('run-reclaim', 'org-abc', asResponse(resC), NEVER);
    await flush();
    expect(sub.subscribe).toHaveBeenCalledTimes(2);
    expect(resC.end).not.toHaveBeenCalled();

    // A's release finally lands and its cleanup() resumes.
    finishReleaseA();
    await flush();

    // A must not UNSUBSCRIBE the channel C just claimed.
    expect(sub.unsubscribe).not.toHaveBeenCalled();
    expect(sub.isSubscribed(channel)).toBe(true);

    // C's stream is genuinely live, not merely heartbeating: a run event reaches it.
    sub.emit('message', channel, JSON.stringify({ type: 'vertex-started', runId: 'run-reclaim' }));
    await flush();
    expect(resC._written.some((f) => f.includes('vertex-started'))).toBe(true);

    // Bookkeeping survived intact: C's own departure still UNSUBSCRIBEs, exactly once.
    resC.emit('close');
    await flush();
    expect(sub.unsubscribe).toHaveBeenCalledTimes(1);
    expect(sub.unsubscribe).toHaveBeenCalledWith(channel);
    expect(sub.isSubscribed(channel)).toBe(false);
  });

  // ── SSE-BUG-003: disconnect during the admit() await is observed ─────────────
  describe('disconnect during the slot-admission await (SSE-BUG-003)', () => {
    it('releases the admitted slot and does NOT subscribe/flush headers when the client disconnected during admit()', async () => {
      // admit() pends; we mark the response destroyed (client gone) before it resolves,
      // reproducing a disconnect during the first await — a window BEFORE the
      // close/error handlers are registered, so the 'close' event is never observed.
      let resolveAdmit!: (r: AdmitResult) => void;
      const pendingSlots = makeSlots({
        admit: jest.fn<Promise<AdmitResult>, [orgId: string, connId: string]>(
          () =>
            new Promise<AdmitResult>((resolve) => {
              resolveAdmit = resolve;
            }),
        ),
      });
      const { service: svc, subscriber: sub } = await buildService({ slots: pendingSlots });

      const res = makeRes();
      const p = svc.subscribe('run-disc', 'org-abc', asResponse(res), NEVER);
      await Promise.resolve(); // reach the pending admit() await

      // Client disconnects while admit() is still in flight.
      res.destroyed = true;
      res.emit('close'); // no handler registered yet — must be re-detected via res.destroyed

      resolveAdmit({ admitted: true, count: 1 });
      await p;
      await flush();

      const connId = connIdFromCall(pendingSlots);
      // The reserved slot is released (not leaked) and we bailed before committing the stream.
      expect(pendingSlots.release).toHaveBeenCalledWith('org-abc', connId);
      expect(sub.subscribe).not.toHaveBeenCalled();
      expect(res.flushHeaders).not.toHaveBeenCalled();
    });
  });

  // ── SSE-PERF-006: release is independent of the UNSUBSCRIBE result ───────────
  it('releases the slot even when UNSUBSCRIBE rejects during cleanup (SSE-PERF-006)', async () => {
    const res = makeRes();
    await service.subscribe('run-unsuberr', 'org-abc', asResponse(res), NEVER);
    await flush();
    const connId = connIdFromCall(slots);

    // The last-writer UNSUBSCRIBE fails; the slot release must still run.
    redis.unsubscribe.mockRejectedValueOnce(new Error('subscriber connection closing'));
    res.emit('close');
    await flush();

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-unsuberr');
    expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
  });

  // ── SSE-TEST-006: fail-open admit followed by release is safe (no negative drift) ──
  it('releases exactly once after a fail-open admission (count:-1), never a phantom decrement (SSE-TEST-006)', async () => {
    const failOpenSlots = makeSlots({ admit: jest.fn().mockResolvedValue({ admitted: true, count: -1 }) });
    const { service: svc, slots: s2 } = await buildService({ slots: failOpenSlots });
    const res = makeRes();
    await svc.subscribe('run-fo', 'org-fo', asResponse(res), NEVER);
    await flush();
    const connId = connIdFromCall(s2);

    res.emit('close');
    await flush();

    // release runs once with the admitted connId; OrgSlotAccountingService.release is an
    // idempotent ZREM, so a release after a fail-open (member-never-added) admit cannot
    // drive the counter negative — see orgSlotAccounting.service.spec.ts.
    expect(s2.release).toHaveBeenCalledTimes(1);
    expect(s2.release).toHaveBeenCalledWith('org-fo', connId);
  });

  // ── SSE-TEST-007: the per-writer payload-runId guard ─────────────────────────
  describe('per-writer payload-runId guard (SSE-TEST-007)', () => {
    it('drops a frame published on the correct channel whose payload runId does not match', async () => {
      const res = makeRes();
      void service.subscribe('run-guard', 'org-abc', asResponse(res), NEVER);
      await flush();

      // Correct channel, but the payload carries a DIFFERENT runId.
      redis.emit('message', runEventsChannel('run-guard'), JSON.stringify({ type: 'vertex-started', runId: 'run-OTHER', v: 'leak' }));
      await flush();

      expect(res._written.some((f) => f.includes('vertex-started'))).toBe(false);
      expect(res._written.some((f) => f.includes('leak'))).toBe(false);
    });

    it('drops a runId-less payload on the correct channel (documents the silent-drop contract)', async () => {
      const res = makeRes();
      void service.subscribe('run-guard2', 'org-abc', asResponse(res), NEVER);
      await flush();

      // Correct channel, but no runId field at all → dispatcher maps to '' → guard drops it.
      redis.emit('message', runEventsChannel('run-guard2'), JSON.stringify({ type: 'vertex-started', v: 'noRunId' }));
      await flush();

      expect(res._written.some((f) => f.includes('vertex-started'))).toBe(false);
      expect(res._written.some((f) => f.includes('noRunId'))).toBe(false);
    });

    it('delivers a frame whose payload runId matches the subscribed runId (guard passes)', async () => {
      const res = makeRes();
      void service.subscribe('run-guard3', 'org-abc', asResponse(res), NEVER);
      await flush();

      redis.emit('message', runEventsChannel('run-guard3'), JSON.stringify({ type: 'vertex-started', runId: 'run-guard3' }));
      await flush();

      expect(res._written.some((f) => f.includes('vertex-started'))).toBe(true);
    });
  });
});

describe('SseFanoutService heartbeat + idle timeout (HIGH: dead-connection reaping)', () => {
  beforeEach(() => {
    jest.useFakeTimers();
  });
  afterEach(() => {
    jest.clearAllTimers();
    jest.useRealTimers();
    delete process.env.SSE_HEARTBEAT_MS;
    delete process.env.SSE_IDLE_TIMEOUT_MS;
    delete process.env.SSE_MAX_SESSION_MS;
    delete process.env.SSE_SUBSCRIBE_TIMEOUT_MS;
  });

  // ── SSE-BUG-002(2): a HUNG first-writer SUBSCRIBE must fail-fast its piggybackers ──
  // The reject path already fail-fasts every piggybacked writer so each EventSource
  // reconnects and re-elects a fresh first-writer. A SUBSCRIBE that simply never
  // settles had no equivalent: the subscriber client is deliberately built with
  // maxRetriesPerRequest:null and no commandTimeout (redisClients.provider.ts), so
  // nothing else ever converts the hang into a rejection.
  describe('bounded first-writer SUBSCRIBE (SSE-BUG-002 part 2)', () => {
    it('fail-fasts the first-writer AND its piggybackers when the SUBSCRIBE hangs past the deadline', async () => {
      process.env.SSE_SUBSCRIBE_TIMEOUT_MS = '10000';
      process.env.SSE_IDLE_TIMEOUT_MS = '600000'; // idle reaper is an order of magnitude away
      const { service, subscriber, slots, logger } = await buildService();
      subscriber.subscribe.mockImplementationOnce(
        () =>
          new Promise<void>(() => {
            /* never settles — wedged subscriber connection */
          }),
      );

      const resA = makeRes(); // first-writer, suspends on the hung SUBSCRIBE
      const resB = makeRes(); // piggybacks onto that pending SUBSCRIBE

      void service.subscribe('run-hang-ff', 'org-abc', asResponse(resA), NEVER);
      await Promise.resolve();
      void service.subscribe('run-hang-ff', 'org-abc', asResponse(resB), NEVER);
      await flush();
      expect(subscriber.subscribe).toHaveBeenCalledTimes(1); // B reused the channel
      expect(resB.end).not.toHaveBeenCalled(); // B looks healthy — heartbeating, event-dead

      // Short of the deadline nothing is torn down.
      jest.advanceTimersByTime(9000);
      await flush(10);
      expect(resA.end).not.toHaveBeenCalled();
      expect(resB.end).not.toHaveBeenCalled();

      // Cross the deadline: the hang becomes a rejection and takes the fail-fast path.
      jest.advanceTimersByTime(2000);
      await flush(10);

      expect(resA.end).toHaveBeenCalled();
      expect(resB.end).toHaveBeenCalled(); // the piggybacker no longer waits out the idle window
      expect(slots.release).toHaveBeenCalledTimes(2); // both slots reclaimed, once each
      expect(subscriber.unsubscribe).not.toHaveBeenCalled(); // never subscribed → no UNSUBSCRIBE
      expect(logger.calls).toContainEqual(
        expect.objectContaining({
          level: 'error',
          message: 'SSE subscribe failed',
          meta: expect.objectContaining({ channel: 'kf:run:run-hang-ff', timedOut: true }) as unknown,
        }),
      );

      // The channel is left clean, so the reconnecting clients re-elect a fresh first-writer.
      subscriber.subscribe.mockResolvedValueOnce(undefined);
      void service.subscribe('run-hang-ff', 'org-abc', asResponse(makeRes()), NEVER);
      await flush(10);
      expect(subscriber.subscribe).toHaveBeenCalledTimes(2);
    });

    it('does not tear down a healthy stream when the SUBSCRIBE resolves before the deadline', async () => {
      process.env.SSE_SUBSCRIBE_TIMEOUT_MS = '10000';
      process.env.SSE_IDLE_TIMEOUT_MS = '600000';
      const { service, subscriber, slots } = await buildService();

      const res = makeRes();
      await service.subscribe('run-fast', 'org-abc', asResponse(res), NEVER);
      await flush(10);

      // Well past the subscribe deadline — the timer must have been cleared on success,
      // so a long-lived healthy stream is never reaped by it.
      jest.advanceTimersByTime(60_000);
      await flush(10);

      expect(res.end).not.toHaveBeenCalled();
      expect(slots.release).not.toHaveBeenCalled();
      expect(subscriber.isSubscribed('kf:run:run-fast')).toBe(true);
    });

    // D-F3: the deadline FIRES *and then* the underlying SUBSCRIBE RESOLVES LATE — the
    // exact interaction subscribeWithDeadline's JSDoc reasons about ("A SUBSCRIBE that
    // RESOLVES late leaves at most one orphaned Redis subscription with no `channels`
    // entry ... the next viewer's SUBSCRIBE — idempotent server-side — re-adopts the
    // channel ... a late resolve needs no compensating UNSUBSCRIBE here"). Neighboring
    // tests cover the pieces separately: the hang-past-deadline fail-fast (SUBSCRIBE
    // never settles), the resolve-BEFORE-deadline healthy path, and late resolves
    // triggered by client/first-writer CLOSE rather than the deadline. This one pins the
    // documented self-heal for deadline-reject THEN late-resolve.
    it('re-adopts an orphaned channel after the deadline fires and the SUBSCRIBE then resolves late (no double-release, no compensating UNSUBSCRIBE)', async () => {
      process.env.SSE_SUBSCRIBE_TIMEOUT_MS = '10000';
      process.env.SSE_IDLE_TIMEOUT_MS = '600000'; // idle reaper an order of magnitude away — isolate the deadline
      const { service, subscriber, slots, logger } = await buildService();

      const channel = runEventsChannel('run-dl-lr');
      // First-writer's SUBSCRIBE hangs past the deadline, then RESOLVES LATE (models
      // ioredis finally landing the server ACK only AFTER subscribeWithDeadline already
      // rejected at the deadline — the maxRetriesPerRequest:null / no-commandTimeout
      // subscriber can pend arbitrarily long).
      let resolveSubscribe!: () => void;
      subscriber.subscribe.mockImplementationOnce(
        () =>
          new Promise<void>((r) => {
            resolveSubscribe = r;
          }),
      );

      const resA = makeRes(); // first-writer, suspends on the pending SUBSCRIBE
      void service.subscribe('run-dl-lr', 'org-abc', asResponse(resA), NEVER);
      await Promise.resolve(); // reach the pending subscribe
      expect(subscriber.subscribe).toHaveBeenCalledTimes(1);

      // Cross the deadline: subscribeWithDeadline rejects → the fail-fast releases A's
      // slot ONCE, ends A, and deletes the channel from the map. subscribedChannels was
      // never populated (the SUBSCRIBE had not resolved), so NO UNSUBSCRIBE is issued.
      jest.advanceTimersByTime(10_000);
      await flush(10);
      expect(resA.end).toHaveBeenCalled();
      expect(slots.release).toHaveBeenCalledTimes(1);
      expect(subscriber.unsubscribe).not.toHaveBeenCalled();
      expect(logger.calls).toContainEqual(
        expect.objectContaining({
          level: 'error',
          message: 'SSE subscribe failed',
          meta: expect.objectContaining({ channel, timedOut: true }) as unknown,
        }),
      );

      // NOW the underlying SUBSCRIBE resolves LATE. Per the JSDoc this is a silent
      // no-op: Promise.race already settled on the timeout rejection, so the late
      // resolution is swallowed — no crash, no double-release, and (deliberately) NO
      // compensating UNSUBSCRIBE. The orphaned Redis subscription self-heals on the next
      // viewer instead.
      expect(() => resolveSubscribe()).not.toThrow();
      await flush(10);
      expect(slots.release).toHaveBeenCalledTimes(1); // NOT double-released by the late resolve
      expect(subscriber.unsubscribe).not.toHaveBeenCalled(); // no compensating UNSUBSCRIBE at the late resolve

      // Self-heal: a LATER viewer of the same run finds a CLEAN map (the fail-fast
      // deleted the channel), so it is elected a FRESH first-writer and issues its OWN
      // idempotent SUBSCRIBE — re-adopting the channel. Exactly one live SUBSCRIBE
      // afterward, and run events fan out to it.
      const resC = makeRes();
      await service.subscribe('run-dl-lr', 'org-abc', asResponse(resC), NEVER);
      await flush(10);
      expect(subscriber.subscribe).toHaveBeenCalledTimes(2); // C re-elected first-writer → its own SUBSCRIBE
      expect(subscriber.isSubscribed(channel)).toBe(true); // exactly one live subscription
      expect(resC.end).not.toHaveBeenCalled();

      subscriber.emit('message', channel, JSON.stringify({ type: 'vertex-started', runId: 'run-dl-lr' }));
      await flush(10);
      expect(resC._written.some((f) => f.includes('vertex-started'))).toBe(true);

      // And the re-adopted subscription is tracked: when C leaves, exactly one UNSUBSCRIBE
      // fires (proving there is a single live subscription, not a leak).
      resC.emit('close');
      await flush(10);
      expect(subscriber.unsubscribe).toHaveBeenCalledTimes(1);
      expect(subscriber.unsubscribe).toHaveBeenCalledWith(channel);
    });
  });

  // ── SSE-BUG-002(1): a hung/wedged subscriber must never pin a socket or leak a slot ──
  // The idle reaper is the BACKSTOP for a hung SUBSCRIBE; the subscribe deadline above
  // normally fires first, so it is pushed beyond the idle window here to isolate the
  // backstop and keep it independently covered.
  it('SSE-BUG-002(1): a first-writer SUBSCRIBE that never resolves is idle-reaped and its slot released', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000';
    process.env.SSE_SUBSCRIBE_TIMEOUT_MS = '900000';
    const { service, subscriber, slots } = await buildService();
    subscriber.subscribe.mockImplementationOnce(
      () =>
        new Promise<void>(() => {
          /* never resolves */
        }),
    );
    const res = makeRes();
    void service.subscribe('run-hang', 'org-abc', asResponse(res), NEVER);
    await Promise.resolve(); // reach the pending subscribe

    jest.advanceTimersByTime(599000);
    expect(res.end).not.toHaveBeenCalled();

    jest.advanceTimersByTime(2000); // cross the idle window
    await flush();
    expect(res.end).toHaveBeenCalled();
    expect(slots.release).toHaveBeenCalledWith('org-abc', connIdFromCall(slots));
    expect(subscriber.unsubscribe).not.toHaveBeenCalled(); // never subscribed → no UNSUBSCRIBE on the wedged client
  });

  it('SSE-BUG-002(1): a wedged UNSUBSCRIBE during cleanup does not block the socket end or the slot release', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000';
    const { service, subscriber, slots } = await buildService();
    const res = makeRes();
    await service.subscribe('run-wedge', 'org-abc', asResponse(res), NEVER);
    await flush();
    const connId = connIdFromCall(slots);
    subscriber.unsubscribe.mockImplementationOnce(
      () =>
        new Promise<void>(() => {
          /* wedged */
        }),
    );

    res.emit('close');
    await flush();

    expect(res.end).toHaveBeenCalled();
    expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
  });

  // ── SSE-SEC-001 Part A: absolute session cap wins over idle-timer resets ──────
  it('SSE-SEC-001-A: reaps a continuously-active stream at the absolute session cap even though the idle timer keeps resetting', async () => {
    process.env.SSE_MAX_SESSION_MS = '900000'; // 15 min
    process.env.SSE_IDLE_TIMEOUT_MS = '600000'; // 10 min
    const { service, subscriber, slots } = await buildService();
    const res = makeRes();
    await service.subscribe('run-cap', 'org-abc', asResponse(res), NEVER);
    const connId = connIdFromCall(slots);

    // Keep the stream "active": a run event every 5 min resets the idle timer, so
    // the 10-min idle reaper never fires.
    jest.advanceTimersByTime(300000);
    subscriber.emit('message', 'kf:run:run-cap', JSON.stringify({ type: 'vertex-started', runId: 'run-cap' }));
    jest.advanceTimersByTime(300000);
    subscriber.emit('message', 'kf:run:run-cap', JSON.stringify({ type: 'vertex-started', runId: 'run-cap' }));
    expect(res.end).not.toHaveBeenCalled(); // 10 min elapsed, idle kept resetting → still open

    jest.advanceTimersByTime(300000); // cross the absolute 15-min cap
    await flush();
    expect(res.end).toHaveBeenCalled();
    expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
    expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-cap');
  });

  it('closes a stream when the token it was opened with expires, before the session cap (sse-gateway-001-01)', async () => {
    process.env.SSE_MAX_SESSION_MS = '900000';
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-exp', 'org-abc', asResponse(res), Date.now() + 60_000);

    jest.advanceTimersByTime(59_000);
    expect(res.end).not.toHaveBeenCalled();
    jest.advanceTimersByTime(1_000);
    await flush();
    expect(res.end).toHaveBeenCalled();
  });

  it('writes a periodic SSE comment heartbeat frame and touches the slot accounting on the heartbeat interval', async () => {
    process.env.SSE_HEARTBEAT_MS = '15000';
    const { service, slots } = await buildService();
    const res = makeRes();
    await service.subscribe('run-hb', 'org-abc', asResponse(res), NEVER);
    const connId = connIdFromCall(slots);

    // No heartbeat written before the interval elapses.
    expect(res._written.some((f) => f.startsWith(':'))).toBe(false);

    jest.advanceTimersByTime(15000);
    expect(res._written.some((f) => f === ': heartbeat\n\n')).toBe(true);
    expect(slots.touch).toHaveBeenCalledWith('org-abc', connId);

    // Fires again on the next tick (it is an interval, not a one-shot).
    const countAfterFirst = res._written.filter((f) => f === ': heartbeat\n\n').length;
    const touchCountAfterFirst = slots.touch.mock.calls.length;
    jest.advanceTimersByTime(15000);
    const countAfterSecond = res._written.filter((f) => f === ': heartbeat\n\n').length;
    expect(countAfterSecond).toBe(countAfterFirst + 1);
    expect(slots.touch.mock.calls.length).toBe(touchCountAfterFirst + 1);
  });

  it('clears the heartbeat interval on cleanup (no writes after client close)', async () => {
    const clearIntervalSpy = jest.spyOn(global, 'clearInterval');
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-hb2', 'org-abc', asResponse(res), NEVER);

    res.emit('close'); // client disconnects → cleanup
    await flush(); // drain async cleanup

    expect(clearIntervalSpy).toHaveBeenCalled();

    // No heartbeat is written after cleanup even when the interval would have fired.
    const before = res._written.length;
    jest.advanceTimersByTime(60000);
    expect(res._written.length).toBe(before);
  });

  it('reaps an idle connection after the idle timeout (cleanup + release)', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000'; // 10 min
    const { service, subscriber, slots } = await buildService();
    const res = makeRes();
    await service.subscribe('run-idle', 'org-abc', asResponse(res), NEVER);
    const connId = connIdFromCall(slots);

    jest.advanceTimersByTime(600000);
    await flush(); // drain async cleanup after timer fires

    expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-idle');
    expect(slots.release).toHaveBeenCalledWith('org-abc', connId);
    expect(res.end).toHaveBeenCalled();
  });

  it('an incoming run event resets the idle timer (active connection is not reaped)', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000';
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-active', 'org-abc', asResponse(res), NEVER);

    // Just before the deadline, a run event arrives → resets the idle timer.
    jest.advanceTimersByTime(599000);
    subscriber.emit('message', 'kf:run:run-active', JSON.stringify({ type: 'vertex-started', runId: 'run-active' }));

    // Advancing past the *original* deadline must NOT reap (timer was reset).
    jest.advanceTimersByTime(2000);
    await flush();
    expect(res.end).not.toHaveBeenCalled();

    // But a full idle window with no events does reap.
    jest.advanceTimersByTime(600000);
    await flush(); // drain async cleanup after timer fires
    expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-active');
  });

  it('clears the idle timer on cleanup', async () => {
    const clearTimeoutSpy = jest.spyOn(global, 'clearTimeout');
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-ct', 'org-abc', asResponse(res), NEVER);

    res.emit('close');
    await flush(); // drain async cleanup
    expect(clearTimeoutSpy).toHaveBeenCalled();
  });

  // ── SSE-PERF-002: backpressure ───────────────────────────────────────────────
  describe('backpressure (SSE-PERF-002)', () => {
    const emit = (subscriber: MockRedis, n: number, type = 'vertex-started'): void => void subscriber.emit('message', 'kf:run:run-bp', JSON.stringify({ type, runId: 'run-bp', n }));

    it('sends every event although the buffer is full, but does not take that for activity (sse-gateway-004-04)', async () => {
      process.env.SSE_IDLE_TIMEOUT_MS = '600000';
      const { service, subscriber } = await buildService();
      const res = makeRes();
      await service.subscribe('run-bp', 'org-abc', asResponse(res), NEVER);

      // One large frame is enough for this, on a healthy connection too.
      res._queueWriteReturn(false);
      emit(subscriber, 1);
      jest.advanceTimersByTime(1000);
      emit(subscriber, 2);
      expect(res._written.filter((f) => f.includes('"n":'))).toHaveLength(2);

      // The idle timer was not reset: at the ORIGINAL deadline the connection is reaped.
      jest.advanceTimersByTime(599000);
      await flush();
      expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-bp');
    });

    it('sends the end of the run although the buffer is full (sse-gateway-004-04)', async () => {
      const { service, subscriber } = await buildService();
      const res = makeRes();
      await service.subscribe('run-bp', 'org-abc', asResponse(res), NEVER);
      res._queueWriteReturn(false);
      emit(subscriber, 1);
      emit(subscriber, 2, RUN_FINISHED_EVENT_TYPE);
      expect(res._written.at(-1)).toContain(RUN_FINISHED_EVENT_TYPE);
      expect(res.end).toHaveBeenCalled();
    });

    it('cuts off a client that is far behind, so that it comes back and asks for what it missed (sse-gateway-004-04)', async () => {
      const { service, subscriber, slots } = await buildService();
      const res = makeRes();
      await service.subscribe('run-bp', 'org-abc', asResponse(res), NEVER);
      res._queueWriteReturn(false);
      emit(subscriber, 1);
      res.writableLength = 1024 * 1024 + 1;
      emit(subscriber, 2);
      jest.advanceTimersByTime(30_001);
      emit(subscriber, 3);
      await flush();

      expect(res._written.some((f) => f.includes('"n":3'))).toBe(false);
      expect(res.destroy).toHaveBeenCalled();
      expect(slots.release).toHaveBeenCalledTimes(1);
    });

    // An event can be larger than the limit, and waits for a moment for a fast client too.
    it('goes on with a client that catches up after a large event (sse-gateway-004-04)', async () => {
      const { service, subscriber } = await buildService();
      const res = makeRes();
      await service.subscribe('run-bp', 'org-abc', asResponse(res), NEVER);
      res._queueWriteReturn(false);
      emit(subscriber, 1);
      res.writableLength = 5 * 1024 * 1024;
      emit(subscriber, 2);
      emit(subscriber, 3);
      res.writableLength = 0;
      res.emit('drain');
      jest.advanceTimersByTime(30_001);
      res._queueWriteReturn(false);
      emit(subscriber, 4);
      res.writableLength = 5 * 1024 * 1024;
      emit(subscriber, 5);
      expect(res._written.filter((f) => f.includes('"n":'))).toHaveLength(5);
      expect(res.destroy).not.toHaveBeenCalled();
    });

    it('cuts off the client with the most, once too much is waiting for all together', async () => {
      const { service, subscriber } = await buildService();
      const viewers = [makeRes(), makeRes(), makeRes()];
      for (const res of viewers) {
        await service.subscribe('run-bp', 'org-abc', asResponse(res), NEVER);
        res._queueWriteReturn(false);
      }
      emit(subscriber, 1);
      [20, 40, 10].forEach((mb, i) => (viewers[i].writableLength = mb * 1024 * 1024));
      emit(subscriber, 2);
      expect(viewers.map((res) => res.destroyed)).toEqual([false, true, false]);
      expect(viewers.map((res) => res._written.some((f) => f.includes('"n":2')))).toEqual([true, false, true]);
      // What a client has taken, or left with, does not count any more.
      emit(subscriber, 3);
      expect(viewers.map((res) => res.destroyed)).toEqual([false, true, false]);
    });

    it('does not keep an ended response for ever whose rest the client never takes', async () => {
      const { service, subscriber } = await buildService();
      const res = makeRes();
      await service.subscribe('run-bp', 'org-abc', asResponse(res), NEVER);
      res.writableLength = 1000;
      emit(subscriber, 1, RUN_FINISHED_EVENT_TYPE);
      await flush();
      expect(res.destroy).not.toHaveBeenCalled();
      jest.advanceTimersByTime(30_000);
      expect(res.destroy).toHaveBeenCalled();
    });

    it('resumes writes and idle-timer resets after drain fires', async () => {
      process.env.SSE_IDLE_TIMEOUT_MS = '600000';
      const { service, subscriber } = await buildService();
      const res = makeRes();
      await service.subscribe('run-drain', 'org-abc', asResponse(res), NEVER);

      res._queueWriteReturn(false);
      subscriber.emit('message', 'kf:run:run-drain', JSON.stringify({ type: 'vertex-started', runId: 'run-drain', n: 1 }));
      await flush();

      // Client catches up.
      res.emit('drain');

      // A subsequent event should now be written and should reset the idle timer.
      jest.advanceTimersByTime(599000);
      subscriber.emit('message', 'kf:run:run-drain', JSON.stringify({ type: 'vertex-started', runId: 'run-drain', n: 2 }));
      await flush();
      expect(res._written.some((f) => f.includes('"n":2'))).toBe(true);

      // Advancing past the ORIGINAL deadline must NOT reap — the timer was reset
      // by the post-drain event.
      jest.advanceTimersByTime(2000);
      await flush();
      expect(res.end).not.toHaveBeenCalled();
    });

    it('the heartbeat write also respects backpressure and does not itself unstick a backed-up connection', async () => {
      process.env.SSE_HEARTBEAT_MS = '15000';
      const { service } = await buildService();
      const res = makeRes();
      await service.subscribe('run-hb-bp', 'org-abc', asResponse(res), NEVER);

      res._queueWriteReturn(false); // heartbeat tick itself backs up
      jest.advanceTimersByTime(15000);
      expect(res._written.filter((f) => f === ': heartbeat\n\n')).toHaveLength(1);

      // Next heartbeat tick must not write while still backed up.
      jest.advanceTimersByTime(15000);
      expect(res._written.filter((f) => f === ': heartbeat\n\n')).toHaveLength(1);
    });
  });
});

// ── RES-SSE-3b: gateway-degraded / gateway-recovered broadcast ────────────
// The subscriber Redis client's own connection-state events (reconnecting/ready)
// are surfaced to EVERY currently-connected client as an out-of-band SSE event —
// bypassing the per-channel/runId `write` filter entirely (writeRaw), since these
// are gateway-level signals, not run events. Wire format documented in the
// broadcastGatewayEvent header comment in sseFanout.service.ts.
describe('SseFanoutService gateway-degraded / gateway-recovered broadcast (RES-SSE-3b)', () => {
  it('broadcasts gateway-degraded to ALL connected clients across DIFFERENT runs/channels when the subscriber enters reconnecting', async () => {
    const { service, subscriber } = await buildService();
    const resA = makeRes();
    const resB = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(resA), NEVER);
    await service.subscribe('run-b', 'org-b', asResponse(resB), NEVER); // wholly different channel
    await flush();

    subscriber.emit('reconnecting');
    await flush();

    expect(resA._written.some((f) => f.startsWith('event: gateway-degraded'))).toBe(true);
    expect(resB._written.some((f) => f.startsWith('event: gateway-degraded'))).toBe(true);
  });

  it('does NOT re-broadcast gateway-degraded on repeated reconnecting events within the same outage episode (sampled once)', async () => {
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    subscriber.emit('reconnecting');
    subscriber.emit('reconnecting'); // ioredis backoff retries fire this repeatedly
    subscriber.emit('reconnecting');
    await flush();

    expect(res._written.filter((f) => f.startsWith('event: gateway-degraded'))).toHaveLength(1);
  });

  it('broadcasts gateway-recovered when the subscriber re-enters ready AFTER a degraded episode', async () => {
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    subscriber.emit('reconnecting');
    subscriber.emit('ready');
    await flush();

    expect(res._written.some((f) => f.startsWith('event: gateway-recovered'))).toBe(true);
  });

  it('does NOT broadcast gateway-recovered on the initial connect (ready with no prior degraded episode)', async () => {
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    subscriber.emit('ready'); // e.g. a benign re-ready with no preceding reconnecting
    await flush();

    expect(res._written.some((f) => f.startsWith('event: gateway-recovered'))).toBe(false);
  });

  it('a second outage episode broadcasts degraded/recovered again (the flag resets on recovery)', async () => {
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    subscriber.emit('reconnecting');
    subscriber.emit('ready');
    await flush();
    subscriber.emit('reconnecting');
    subscriber.emit('ready');
    await flush();

    expect(res._written.filter((f) => f.startsWith('event: gateway-degraded'))).toHaveLength(2);
    expect(res._written.filter((f) => f.startsWith('event: gateway-recovered'))).toHaveLength(2);
  });

  it('the broadcast frame is well-formed SSE: event: <type>\\ndata: <json>\\n\\n', async () => {
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    subscriber.emit('reconnecting');
    await flush();

    const frame = res._written.find((f) => f.startsWith('event: gateway-degraded'));
    expect(frame).toMatch(/^event: gateway-degraded\ndata: .*\n\n$/);
    const dataLine = (frame ?? '').split('\n')[1].slice('data: '.length);
    expect(() => {
      JSON.parse(dataLine);
    }).not.toThrow();
  });

  it('a throwing writer during broadcast does not abort delivery to other connections (mirrors SSE-BUG-002(3))', async () => {
    const { service, subscriber } = await buildService();
    const resA = makeRes();
    const resB = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(resA), NEVER);
    await service.subscribe('run-b', 'org-b', asResponse(resB), NEVER);
    await flush();

    resA.write.mockImplementationOnce(() => {
      throw new Error('socket exploded');
    });

    expect(() => subscriber.emit('reconnecting')).not.toThrow();
    await flush();

    expect(resB._written.some((f) => f.startsWith('event: gateway-degraded'))).toBe(true);
  });

  it('a disconnected connection receives no further broadcast frames (removed from the tracked set)', async () => {
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    res.emit('close');
    await flush();
    const before = res._written.length;

    subscriber.emit('reconnecting');
    await flush();

    expect(res._written.length).toBe(before);
  });
});

// ── RES-SSE-4a: SIGTERM drain via beforeApplicationShutdown ───────────────
describe('SseFanoutService SIGTERM drain (RES-SSE-4a)', () => {
  afterEach(() => {
    delete process.env.SHUTDOWN_DRAIN_MS;
  });

  it('rejects NEW streams with 503 + Retry-After once draining, without consuming a per-org slot', async () => {
    const { service, slots } = await buildService();
    void service.beforeApplicationShutdown('SIGTERM');
    await flush();

    const res = makeRes();
    await service.subscribe('run-late', 'org-abc', asResponse(res), NEVER);

    expect(res.statusCode).toBe(503);
    expect(res.setHeader).toHaveBeenCalledWith('Retry-After', expect.any(String) as string);
    expect(res.end).toHaveBeenCalled();
    expect(slots.admit).not.toHaveBeenCalled();
  });

  it('refuses a stream whose admission was under way when the drain began, and gives its slot back', async () => {
    const { service, slots } = await buildService();
    let admit!: (result: AdmitResult) => void;
    slots.admit.mockReturnValueOnce(new Promise((resolve) => (admit = resolve)));
    const res = makeRes();
    const opened = service.subscribe('run-mid', 'org-abc', asResponse(res), NEVER);
    await service.beforeApplicationShutdown('SIGTERM');
    admit({ admitted: true, count: 1 });
    await opened;

    expect(res.statusCode).toBe(503);
    expect(slots.release).toHaveBeenCalledWith('org-abc', connIdFromCall(slots));
  });

  it('broadcasts a gateway-shutdown event to every already-connected client', async () => {
    const { service } = await buildService();
    const resA = makeRes();
    const resB = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(resA), NEVER);
    await service.subscribe('run-b', 'org-b', asResponse(resB), NEVER);
    await flush();

    void service.beforeApplicationShutdown('SIGTERM');
    await flush();

    expect(resA._written.some((f) => f.startsWith('event: gateway-shutdown'))).toBe(true);
    expect(resB._written.some((f) => f.startsWith('event: gateway-shutdown'))).toBe(true);
  });

  it('does NOT reject existing (already-admitted) streams — only NEW subscribe() calls', async () => {
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    void service.beforeApplicationShutdown('SIGTERM');
    await flush();

    expect(res.statusCode).toBe(200);
    expect(res.end).not.toHaveBeenCalled();
  });

  it('resolves BEFORE the full SHUTDOWN_DRAIN_MS window once all connections close naturally', async () => {
    jest.useFakeTimers();
    process.env.SHUTDOWN_DRAIN_MS = '4000';
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();

    const shutdownPromise = service.beforeApplicationShutdown('SIGTERM');
    await flush();

    res.emit('close'); // client reacts to gateway-shutdown and disconnects promptly
    await flush();

    // Advance far short of the 4s window — if the implementation always waited
    // out the full window, this assertion would time out (the promise mock
    // never resolves without further fake-timer advancement).
    await jest.advanceTimersByTimeAsync(200);
    await expect(shutdownPromise).resolves.toBeUndefined();
    jest.useRealTimers();
  });

  it('waits up to SHUTDOWN_DRAIN_MS then proceeds even when a connection never closes', async () => {
    jest.useFakeTimers();
    process.env.SHUTDOWN_DRAIN_MS = '4000';
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-stuck', 'org-abc', asResponse(res), NEVER);
    await flush();

    let resolved = false;
    const shutdownPromise = service.beforeApplicationShutdown('SIGTERM').then(() => {
      resolved = true;
    });
    await flush();

    await jest.advanceTimersByTimeAsync(3000);
    expect(resolved).toBe(false); // still short of the 4s deadline

    await jest.advanceTimersByTimeAsync(1200); // cross the deadline
    await shutdownPromise;
    expect(resolved).toBe(true);
    jest.useRealTimers();
  });

  it('SHUTDOWN_DRAIN_MS overrides the default window', async () => {
    jest.useFakeTimers();
    process.env.SHUTDOWN_DRAIN_MS = '500';
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-stuck2', 'org-abc', asResponse(res), NEVER);
    await flush();

    let resolved = false;
    const shutdownPromise = service.beforeApplicationShutdown('SIGTERM').then(() => {
      resolved = true;
    });
    await flush();

    await jest.advanceTimersByTimeAsync(600); // past the overridden 500ms window
    await shutdownPromise;
    expect(resolved).toBe(true);
    jest.useRealTimers();
  });

  it('resolves immediately when there are no live connections to drain', async () => {
    const { service } = await buildService();
    await expect(service.beforeApplicationShutdown('SIGTERM')).resolves.toBeUndefined();
  });
});

// ── RES-SSE-4b: process-wide soft connection ceiling ───────────────────────
describe('SseFanoutService process-wide soft connection ceiling (RES-SSE-4b)', () => {
  afterEach(() => {
    delete process.env.MAX_TOTAL_CONNECTIONS;
  });

  it('rejects with 429 + Retry-After once the process-wide ceiling is reached, without consuming a per-org slot', async () => {
    process.env.MAX_TOTAL_CONNECTIONS = '1';
    const { service, slots } = await buildService();
    const res1 = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res1), NEVER);
    await flush();
    expect(res1.statusCode).toBe(200);

    slots.admit.mockClear();
    const res2 = makeRes();
    await service.subscribe('run-b', 'org-b', asResponse(res2), NEVER);

    expect(res2.statusCode).toBe(429);
    expect(res2.setHeader).toHaveBeenCalledWith('Retry-After', expect.any(String) as string);
    expect(res2.end).toHaveBeenCalledWith(JSON.stringify({ error: 'too_many_connections', limit: 1 }));
    expect(slots.admit).not.toHaveBeenCalled();
  });

  it('admits normally while under the ceiling', async () => {
    process.env.MAX_TOTAL_CONNECTIONS = '5';
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    await flush();
    expect(res.statusCode).toBe(200);
  });

  it('frees a ceiling slot when a connection disconnects, admitting the next one', async () => {
    process.env.MAX_TOTAL_CONNECTIONS = '1';
    const { service } = await buildService();
    const res1 = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res1), NEVER);
    await flush();

    res1.emit('close');
    await flush();

    const res2 = makeRes();
    await service.subscribe('run-b', 'org-b', asResponse(res2), NEVER);
    await flush();
    expect(res2.statusCode).toBe(200);
  });

  it('the draining check (503) wins over the ceiling check (429) while draining', async () => {
    process.env.MAX_TOTAL_CONNECTIONS = '1';
    const { service } = await buildService();
    void service.beforeApplicationShutdown('SIGTERM');
    await flush();

    const res = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res), NEVER);
    expect(res.statusCode).toBe(503);
  });

  it('MAX_TOTAL_CONNECTIONS overrides the default ceiling', async () => {
    process.env.MAX_TOTAL_CONNECTIONS = '2';
    const { service } = await buildService();
    const res1 = makeRes();
    const res2 = makeRes();
    await service.subscribe('run-a', 'org-a', asResponse(res1), NEVER);
    await flush();
    await service.subscribe('run-b', 'org-b', asResponse(res2), NEVER);
    await flush();
    expect(res1.statusCode).toBe(200);
    expect(res2.statusCode).toBe(200);

    const res3 = makeRes();
    await service.subscribe('run-c', 'org-c', asResponse(res3), NEVER);
    expect(res3.statusCode).toBe(429);
  });
});
