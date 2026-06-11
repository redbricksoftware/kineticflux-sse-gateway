import { Test, TestingModule } from '@nestjs/testing';
import { EventEmitter } from 'node:events';
import type { Response } from 'express';
import { KFLogger } from '@kineticflux/logger';
import { SseFanoutService } from './sseFanout.service.js';
import { SUBSCRIBER_REDIS, COMMAND_REDIS } from '../redis/tokens.js';
import { runEventsChannel, RUN_EVENTS_CHANNEL_PREFIX } from '../constants.js';

/** Mock Express Response capturing written SSE frames + emitting lifecycle events. */
interface MockRes {
  statusCode: number;
  writableEnded: boolean;
  setHeader: jest.Mock;
  flushHeaders: jest.Mock;
  write: jest.Mock;
  end: jest.Mock;
  on: (event: string, cb: (...args: unknown[]) => void) => EventEmitter;
  emit: (event: string, ...args: unknown[]) => boolean;
  /** Test-only accessor for the SSE frames written to the stream. */
  _written: string[];
}

function makeRes(): MockRes {
  const written: string[] = [];
  const emitter = new EventEmitter();
  const obj: MockRes = {
    statusCode: 200,
    writableEnded: false,
    setHeader: jest.fn(),
    flushHeaders: jest.fn(),
    write: jest.fn((chunk: string) => written.push(chunk)),
    end: jest.fn(() => {
      obj.writableEnded = true;
    }),
    on: (event: string, cb: (...args: unknown[]) => void) => emitter.on(event, cb),
    emit: (event: string, ...args: unknown[]) => emitter.emit(event, ...args),
    _written: written,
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
}

function makeRedis(): MockRedis {
  const emitter = new EventEmitter();
  emitter.setMaxListeners(100); // avoid false MaxListeners warnings in tests
  return {
    subscribe: jest.fn().mockResolvedValue(undefined),
    unsubscribe: jest.fn().mockResolvedValue(undefined),
    on: (event: string, cb: (...args: unknown[]) => void) => emitter.on(event, cb),
    emit: (event: string, ...args: unknown[]) => emitter.emit(event, ...args),
    listenerCount: (event: string) => emitter.listenerCount(event),
  };
}

/** Pipeline mock returned by multi() — supports incr + expire chaining. */
interface MockPipeline {
  incr: (key: string) => MockPipeline;
  expire: (key: string, ttl: number) => MockPipeline;
  exec: () => Promise<[[null, number], [null, number]]>;
}

/** Mock command Redis that emulates a real per-key INCR/DECR counter + multi pipeline. */
interface MockCommandRedis {
  incr: jest.Mock;
  decr: jest.Mock;
  expire: jest.Mock;
  multi: jest.Mock;
  /** Test-only view of the in-memory counter map. */
  _counts: Map<string, number>;
}

function makeCommandRedis(): MockCommandRedis {
  const counts = new Map<string, number>();
  const obj: MockCommandRedis = {
    incr: jest.fn((key: string) => {
      const next = (counts.get(key) ?? 0) + 1;
      counts.set(key, next);
      return Promise.resolve(next);
    }),
    decr: jest.fn((key: string) => {
      const next = (counts.get(key) ?? 0) - 1;
      counts.set(key, next);
      return Promise.resolve(next);
    }),
    expire: jest.fn().mockResolvedValue(1),
    multi: jest.fn(() => {
      let capturedIncrKey = '';
      const pipeline: MockPipeline = {
        incr: (key: string) => {
          capturedIncrKey = key;
          return pipeline;
        },
        expire: (_key: string, _ttl: number) => pipeline,
        exec: (): Promise<[[null, number], [null, number]]> => {
          const next = (counts.get(capturedIncrKey) ?? 0) + 1;
          counts.set(capturedIncrKey, next);
          return Promise.resolve([
            [null, next],
            [null, 1],
          ]);
        },
      };
      return pipeline;
    }),
    _counts: counts,
  };
  return obj;
}

interface LoggerMock {
  log: jest.Mock;
  info: jest.Mock;
  warn: jest.Mock;
  error: jest.Mock;
  debug: jest.Mock;
}

function makeLogger(): LoggerMock {
  return { log: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() };
}

interface BuiltService {
  service: SseFanoutService;
  subscriber: MockRedis;
  command: MockCommandRedis;
  logger: LoggerMock;
}

async function buildService(overrides?: { subscriber?: MockRedis; command?: MockCommandRedis; logger?: LoggerMock }): Promise<BuiltService> {
  const subscriber = overrides?.subscriber ?? makeRedis();
  const command = overrides?.command ?? makeCommandRedis();
  const logger = overrides?.logger ?? makeLogger();
  const module: TestingModule = await Test.createTestingModule({
    providers: [SseFanoutService, { provide: SUBSCRIBER_REDIS, useValue: subscriber }, { provide: COMMAND_REDIS, useValue: command }, { provide: KFLogger, useValue: logger }],
  }).compile();
  const service = module.get(SseFanoutService);
  service.onModuleInit(); // register the single dispatcher
  return { service, subscriber, command, logger };
}

/** Pass a MockRes to the service, which expects an Express Response. */
const asResponse = (res: MockRes): Response => res as unknown as Response;

/** Flush microtasks so the awaited multi().exec() / subscribe complete and writers register. */
function flush(depth = 5): Promise<void> {
  let p = Promise.resolve();
  for (let i = 0; i < depth; i++) p = p.then(() => Promise.resolve());
  return p;
}

describe('SseFanoutService', () => {
  let service: SseFanoutService;
  let redis: MockRedis;
  let command: MockCommandRedis;

  beforeEach(async () => {
    const built = await buildService();
    service = built.service;
    redis = built.subscriber;
    command = built.command;
  });

  it('subscribes to the correct channel and writes SSE frames for incoming messages', async () => {
    const res = makeRes();
    void service.subscribe('run-123', 'org-abc', asResponse(res));
    await flush();

    redis.emit('message', 'kf:run:run-123', JSON.stringify({ type: 'vertex-started', runId: 'run-123', vertexId: 'v1' }));
    await flush();

    expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-123');
    expect(res.setHeader).toHaveBeenCalledWith('Content-Type', 'text/event-stream');
    expect(res.flushHeaders).toHaveBeenCalled();
    expect(res._written.some((f: string) => f.includes('event: vertex-started'))).toBe(true);
    expect(res._written.some((f: string) => f.includes('"runId":"run-123"'))).toBe(true);
  });

  it('subscribes to the channel derived from the shared prefix (MEDIUM-4)', async () => {
    const res = makeRes();
    const runId = 'run-xyz';
    void service.subscribe(runId, 'org-abc', asResponse(res));
    await flush();
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ type: 'run-finished', runId }));
    await flush();
    expect(redis.subscribe).toHaveBeenCalledWith(runEventsChannel(runId));
    expect(runEventsChannel(runId)).toBe(`${RUN_EVENTS_CHANNEL_PREFIX}${runId}`);
  });

  it('strips CR/LF from the event type before writing the SSE frame (MEDIUM-5)', async () => {
    const res = makeRes();
    const runId = 'run-evil';
    void service.subscribe(runId, 'org-abc', asResponse(res));
    await flush();

    const evil = JSON.stringify({ type: 'run-finished\ndata: injected', runId });
    redis.emit('message', runEventsChannel(runId), evil);
    await flush();

    const frame = res._written.join('');
    expect(frame).toContain('event: run-finisheddata: injected');
    expect(frame).not.toMatch(/event: run-finished\ndata: injected/);
  });

  // ── SSE-GW-9: undefined/non-string type fallback ─────────────────────────────
  it('SSE-GW-9: missing/non-string type produces event: message (not event: undefined/null/123)', async () => {
    const res = makeRes();
    const runId = 'run-undef-type';
    void service.subscribe(runId, 'org-abc', asResponse(res));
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
    void service.subscribe('run-po', 'org-abc', asResponse(resA));
    await flush();
    void service.subscribe('run-po', 'org-abc', asResponse(resB));
    await flush();
    void service.subscribe('run-po', 'org-abc', asResponse(resC));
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
    void service.subscribe('run-456', 'org-abc', asResponse(res));
    await flush();

    redis.emit('message', 'kf:run:run-456', JSON.stringify({ type: 'run-finished', runId: 'run-456' }));
    await flush(); // drain async cleanup (unsubscribe + decr + end)

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-456');
    expect(res.end).toHaveBeenCalled();
  });

  // ── SSE-GW-8: INCR error → WARN + fail-open ──────────────────────────────────
  it('SSE-GW-8: logs WARN and admits connection (fail-open) when multi().exec() returns an error slot', async () => {
    const command3 = makeCommandRedis();
    // Override multi to simulate a Redis error on the INCR slot
    command3.multi.mockImplementationOnce(() => {
      const pipeline = {
        incr: () => pipeline,
        expire: () => pipeline,
        exec: () =>
          Promise.resolve([
            [new Error('Redis EXECABORT'), null], // error slot
            [null, 1],
          ]),
      };
      return pipeline;
    });
    const logger3 = makeLogger();
    const { service: svc3 } = await buildService({ command: command3, logger: logger3 });

    const res = makeRes();
    await svc3.subscribe('run-gw8', 'org-gw8', asResponse(res));
    await flush();

    // WARN must be emitted with orgId context.
    expect(logger3.warn).toHaveBeenCalledWith(expect.stringContaining('slot INCR returned error'), expect.objectContaining({ orgId: 'org-gw8' }));

    // Connection is admitted (fail-open) — not 429'd.
    expect(res.statusCode).toBe(200);
    expect(res.end).not.toHaveBeenCalled(); // not ended (still open)
  });

  it('uses Redis multi pipeline for the per-org slot and 429s over limit (LOW-4 + SSE-4)', async () => {
    process.env.SSE_PER_ORG_LIMIT = '50';
    const command2 = makeCommandRedis();
    // Override multi to simulate already-over-limit: incr returns 51
    command2.multi.mockImplementationOnce(() => {
      const pipeline = {
        incr: () => pipeline,
        expire: () => pipeline,
        exec: () =>
          Promise.resolve([
            [null, 51],
            [null, 1],
          ]),
      };
      return pipeline;
    });
    const { service: svc2 } = await buildService({ command: command2 });

    const res = makeRes();
    await svc2.subscribe('r1', 'o1', asResponse(res));

    expect(command2.multi).toHaveBeenCalled();
    expect(command2.decr).toHaveBeenCalledWith('sse:conn:o1'); // rolled back
    expect(res.statusCode).toBe(429);
    expect(res.end).toHaveBeenCalledWith(JSON.stringify({ error: 'too_many_streams', limit: 50 }));

    delete process.env.SSE_PER_ORG_LIMIT;
  });

  it('cleans up on client disconnect (res close event) and decrements the slot', async () => {
    const res = makeRes();
    await service.subscribe('run-789', 'org-abc', asResponse(res));
    await flush();

    res.emit('close');
    await flush(); // drain async cleanup (unsubscribe + decr + end)

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-789');
    expect(command.decr).toHaveBeenCalledWith('sse:conn:org-abc');
  });

  it('filters messages from other channels (wrong ch argument)', async () => {
    const res = makeRes();
    void service.subscribe('run-aaa', 'org-abc', asResponse(res));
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
    void service.subscribe('run-dc', 'org-abc', asResponse(res));
    await flush();

    redis.emit('message', 'kf:run:run-dc', JSON.stringify({ type: 'run-finished', runId: 'run-dc' }));
    res.emit('close');
    await flush(); // drain both concurrent async cleanups

    expect(redis.unsubscribe).toHaveBeenCalledTimes(1);
    expect(command.decr).toHaveBeenCalledTimes(1);
  });

  it('logs unparseable messages via KFLogger with channel + length only (LOW-3)', async () => {
    const { service: svc3, subscriber: sub3, logger } = await buildService();
    const res = makeRes();
    void svc3.subscribe('run-bad', 'org-abc', asResponse(res));
    await flush();

    sub3.emit('message', 'kf:run:run-bad', 'not-json{');
    // resolve via a follow-up valid run-finished
    sub3.emit('message', 'kf:run:run-bad', JSON.stringify({ type: 'run-finished', runId: 'run-bad' }));
    await flush();

    expect(logger.warn).toHaveBeenCalledWith(
      'Unparseable SSE message (dispatcher)',
      expect.objectContaining({
        channel: 'kf:run:run-bad',
        byteLength: 'not-json{'.length,
      }),
    );
    // raw body never logged
    const loggedArgs = logger.warn.mock.calls.flat();
    expect(JSON.stringify(loggedArgs)).not.toContain('not-json{');
  });

  // ── SSE-1: multi-viewer regression ───────────────────────────────────────────
  it('SSE-1: first client disconnect does NOT unsubscribe the channel while a second client is still active', async () => {
    const resA = makeRes();
    const resB = makeRes();

    // Both subscribe to the same runId on the same service instance.
    void service.subscribe('run-mv', 'org-abc', asResponse(resA));
    await flush();
    void service.subscribe('run-mv', 'org-abc', asResponse(resB));
    await flush();

    // SUBSCRIBE should have been called exactly ONCE (second call reuses the channel).
    expect(redis.subscribe).toHaveBeenCalledTimes(1);
    expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-mv');

    // First client disconnects.
    resA.emit('close');
    await flush(); // drain async cleanup for resA

    // Channel is still in use by resB — MUST NOT unsubscribe yet.
    expect(redis.unsubscribe).not.toHaveBeenCalled();

    // A message must still reach resB.
    redis.emit('message', 'kf:run:run-mv', JSON.stringify({ type: 'vertex-started', runId: 'run-mv' }));
    await flush();
    expect(resB._written.some((f) => f.includes('vertex-started'))).toBe(true);

    // Second client disconnects → now unsubscribe.
    resB.emit('close');
    await flush(); // drain async cleanup for resB
    expect(redis.unsubscribe).toHaveBeenCalledTimes(1);
    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-mv');
  });

  // ── SSE-2: single listener ────────────────────────────────────────────────────
  it('SSE-2: exactly ONE "message" listener is registered on the subscriber regardless of subscribe count', async () => {
    // One listener was registered by onModuleInit() in buildService().
    expect(redis.listenerCount('message')).toBe(1);

    // Opening several more subscriptions must NOT add more listeners.
    void service.subscribe('run-s1', 'org-x', asResponse(makeRes()));
    void service.subscribe('run-s2', 'org-x', asResponse(makeRes()));
    void service.subscribe('run-s3', 'org-x', asResponse(makeRes()));
    await flush();

    expect(redis.listenerCount('message')).toBe(1);
  });

  // ── SSE-GW-1: close registered before subscribe await ────────────────────────
  it("SSE-GW-1: cleanup runs and slot is DECR'd when client disconnects during await subscribe", async () => {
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
    const subscribePromise = service.subscribe('run-gw1', 'org-abc', asResponse(res));

    // Drain the microtasks up to (but not including) the subscribe resolution.
    await Promise.resolve();

    // Client disconnects while subscribe is still awaiting.
    res.emit('close');

    // Let cleanup's decr (and any other microtasks) settle.
    await flush();

    // Now allow subscribe to complete — cleanup should NOT double-decr.
    resolveSubscribe();
    await subscribePromise;
    await flush();

    // Slot must be DECR'd exactly once (no double-decrement).
    expect(command.decr).toHaveBeenCalledWith('sse:conn:org-abc');
    expect(command.decr).toHaveBeenCalledTimes(1);
  });

  // sse-gateway-02-F3 / sse-gateway-01-F1: The heartbeat setInterval must NOT be
  // created when the client disconnects during the first-writer subscribe await.
  // Before the fix, execution continued past the `await subscriber.subscribe()` even
  // after cleanup() ran, unconditionally creating a new setInterval that was never
  // cleared — orphaning the timer and pinning the event loop.
  it('sse-gateway-02-F3: does NOT create a heartbeat interval when client disconnects during await subscribe', async () => {
    jest.useFakeTimers();
    try {
      const setIntervalSpy = jest.spyOn(global, 'setInterval');

      let resolveSubscribe!: () => void;
      const { service: svc, subscriber: sub, command: c } = await buildService();
      sub.subscribe.mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            resolveSubscribe = resolve;
          }),
      );

      const res = makeRes();
      const subscribePromise = svc.subscribe('run-leak', 'org-abc', asResponse(res));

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
      // Cleanup decremented the slot.
      expect(c.decr).toHaveBeenCalledWith('sse:conn:org-abc');

      setIntervalSpy.mockRestore();
    } finally {
      jest.useRealTimers();
    }
  });

  // ── subscribe-failure rollback (Task B review #4) ────────────────────────────
  it('rolls back the slot + channel and ends the response when the first-writer SUBSCRIBE rejects', async () => {
    redis.subscribe.mockRejectedValueOnce(new Error('redis down'));

    const res = makeRes();
    // Must resolve (not throw) even though subscribe rejected.
    await expect(service.subscribe('run-fail', 'org-abc', asResponse(res))).resolves.toBeUndefined();

    // Slot was incremented (via multi) then rolled back.
    expect(command.decr).toHaveBeenCalledWith('sse:conn:org-abc');
    expect(command._counts.get('sse:conn:org-abc')).toBe(0);

    // Response ended.
    expect(res.end).toHaveBeenCalled();

    // No phantom channel entry left behind: a fresh subscribe to the SAME channel
    // must trigger a brand-new SUBSCRIBE (proving the map entry was removed).
    redis.subscribe.mockResolvedValueOnce(undefined);
    const res2 = makeRes();
    void service.subscribe('run-fail', 'org-abc', asResponse(res2));
    await flush();
    expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-fail');
    expect(redis.subscribe).toHaveBeenCalledTimes(2); // first (rejected) + second (fresh)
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
  });

  it('writes a periodic SSE comment heartbeat frame on the heartbeat interval', async () => {
    process.env.SSE_HEARTBEAT_MS = '15000';
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-hb', 'org-abc', asResponse(res));

    // No heartbeat written before the interval elapses.
    expect(res._written.some((f) => f.startsWith(':'))).toBe(false);

    jest.advanceTimersByTime(15000);
    expect(res._written.some((f) => f === ': heartbeat\n\n')).toBe(true);

    // Fires again on the next tick (it is an interval, not a one-shot).
    const countAfterFirst = res._written.filter((f) => f === ': heartbeat\n\n').length;
    jest.advanceTimersByTime(15000);
    const countAfterSecond = res._written.filter((f) => f === ': heartbeat\n\n').length;
    expect(countAfterSecond).toBe(countAfterFirst + 1);
  });

  it('clears the heartbeat interval on cleanup (no writes after client close)', async () => {
    const clearIntervalSpy = jest.spyOn(global, 'clearInterval');
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-hb2', 'org-abc', asResponse(res));

    res.emit('close'); // client disconnects → cleanup
    await flush(); // drain async cleanup

    expect(clearIntervalSpy).toHaveBeenCalled();

    // No heartbeat is written after cleanup even when the interval would have fired.
    const before = res._written.length;
    jest.advanceTimersByTime(60000);
    expect(res._written.length).toBe(before);
  });

  it('reaps an idle connection after the idle timeout (cleanup + decr)', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000'; // 10 min
    const { service, subscriber, command } = await buildService();
    const res = makeRes();
    await service.subscribe('run-idle', 'org-abc', asResponse(res));

    jest.advanceTimersByTime(600000);
    await flush(); // drain async cleanup after timer fires

    expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-idle');
    expect(command.decr).toHaveBeenCalledWith('sse:conn:org-abc');
    expect(res.end).toHaveBeenCalled();
  });

  it('an incoming run event resets the idle timer (active connection is not reaped)', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000';
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-active', 'org-abc', asResponse(res));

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
    await service.subscribe('run-ct', 'org-abc', asResponse(res));

    res.emit('close');
    await flush(); // drain async cleanup
    expect(clearTimeoutSpy).toHaveBeenCalled();
  });
});
