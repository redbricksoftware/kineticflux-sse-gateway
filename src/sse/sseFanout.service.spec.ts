import { Test, TestingModule } from '@nestjs/testing';
import { EventEmitter } from 'events';
import { KFLogger } from '@kineticflux/logger';
import { SseFanoutService, SUBSCRIBER_REDIS, COMMAND_REDIS } from './sseFanout.service.js';
import { runEventsChannel, RUN_EVENTS_CHANNEL_PREFIX } from '../constants.js';

function makeRes() {
  const written: string[] = [];
  const emitter = new EventEmitter();
  const obj: any = {
    statusCode: 200,
    writableEnded: false,
    setHeader: jest.fn(),
    flushHeaders: jest.fn(),
    write: jest.fn((chunk: string) => written.push(chunk)),
    end: jest.fn(() => { obj.writableEnded = true; }),
    on: (event: string, cb: (...args: any[]) => void) => emitter.on(event, cb),
    emit: (event: string, ...args: any[]) => emitter.emit(event, ...args),
    _written: written,
  };
  return obj;
}

function makeRedis() {
  const emitter = new EventEmitter();
  return {
    subscribe: jest.fn().mockResolvedValue(undefined),
    unsubscribe: jest.fn().mockResolvedValue(undefined),
    on: (event: string, cb: (...args: any[]) => void) => emitter.on(event, cb),
    removeListener: jest.fn((event: string, cb: (...args: any[]) => void) => emitter.removeListener(event, cb)),
    emit: (event: string, ...args: any[]) => emitter.emit(event, ...args),
  } as any;
}

/** Mock command Redis that emulates a real per-key INCR/DECR counter. */
function makeCommandRedis() {
  const counts = new Map<string, number>();
  return {
    incr: jest.fn(async (key: string) => {
      const next = (counts.get(key) ?? 0) + 1;
      counts.set(key, next);
      return next;
    }),
    decr: jest.fn(async (key: string) => {
      const next = (counts.get(key) ?? 0) - 1;
      counts.set(key, next);
      return next;
    }),
    expire: jest.fn().mockResolvedValue(1),
    _counts: counts,
  } as any;
}

function makeLogger() {
  return { log: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() } as any;
}

async function buildService(overrides?: {
  subscriber?: any;
  command?: any;
  logger?: any;
}): Promise<{ service: SseFanoutService; subscriber: any; command: any; logger: any }> {
  const subscriber = overrides?.subscriber ?? makeRedis();
  const command = overrides?.command ?? makeCommandRedis();
  const logger = overrides?.logger ?? makeLogger();
  const module: TestingModule = await Test.createTestingModule({
    providers: [
      SseFanoutService,
      { provide: SUBSCRIBER_REDIS, useValue: subscriber },
      { provide: COMMAND_REDIS, useValue: command },
      { provide: KFLogger, useValue: logger },
    ],
  }).compile();
  return { service: module.get(SseFanoutService), subscriber, command, logger };
}

/** Flush microtasks so the awaited incr/expire complete and the message handler registers. */
function flush(): Promise<void> {
  return Promise.resolve().then(() => Promise.resolve()).then(() => Promise.resolve());
}

describe('SseFanoutService', () => {
  let service: SseFanoutService;
  let redis: ReturnType<typeof makeRedis>;
  let command: ReturnType<typeof makeCommandRedis>;

  beforeEach(async () => {
    const built = await buildService();
    service = built.service;
    redis = built.subscriber;
    command = built.command;
  });

  it('subscribes to the correct channel and writes SSE frames for incoming messages', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-123', 'org-abc', res);
    await flush();

    redis.emit('message', 'kf:run:run-123', JSON.stringify({ type: 'vertex-started', runId: 'run-123', vertexId: 'v1' }));
    await promise;

    expect(redis.subscribe).toHaveBeenCalledWith('kf:run:run-123');
    expect(res.setHeader).toHaveBeenCalledWith('Content-Type', 'text/event-stream');
    expect(res.flushHeaders).toHaveBeenCalled();
    expect(res._written.some((f: string) => f.includes('event: vertex-started'))).toBe(true);
    expect(res._written.some((f: string) => f.includes('"runId":"run-123"'))).toBe(true);
  });

  it('subscribes to the channel derived from the shared prefix (MEDIUM-4)', async () => {
    const res = makeRes();
    const runId = 'run-xyz';
    const promise = service.subscribe(runId, 'org-abc', res);
    await flush();
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ type: 'run-finished', runId }));
    await promise;
    expect(redis.subscribe).toHaveBeenCalledWith(runEventsChannel(runId));
    expect(runEventsChannel(runId)).toBe(`${RUN_EVENTS_CHANNEL_PREFIX}${runId}`);
  });

  it('strips CR/LF from the event type before writing the SSE frame (MEDIUM-5)', async () => {
    const res = makeRes();
    const runId = 'run-evil';
    const promise = service.subscribe(runId, 'org-abc', res);
    await flush();

    const evil = JSON.stringify({ type: 'run-finished\ndata: injected', runId });
    redis.emit('message', runEventsChannel(runId), evil);
    await promise;

    const frame = (res._written as string[]).join('');
    expect(frame).toContain('event: run-finisheddata: injected');
    expect(frame).not.toMatch(/event: run-finished\ndata: injected/);
  });

  it('unsubscribes and ends response on run-finished event', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-456', 'org-abc', res);
    await flush();

    redis.emit('message', 'kf:run:run-456', JSON.stringify({ type: 'run-finished', runId: 'run-456' }));
    await promise;

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-456');
    expect(res.end).toHaveBeenCalled();
  });

  it('uses Redis INCR/DECR for the per-org slot and 429s over limit (LOW-4)', async () => {
    process.env.SSE_PER_ORG_LIMIT = '50';
    const command2 = makeCommandRedis();
    command2.incr.mockResolvedValueOnce(51); // first call: already over limit
    const { service: svc2 } = await buildService({ command: command2 });

    const res = makeRes();
    await svc2.subscribe('r1', 'o1', res);

    expect(command2.incr).toHaveBeenCalledWith('sse:conn:o1');
    expect(command2.decr).toHaveBeenCalledWith('sse:conn:o1'); // rolled back
    expect(res.statusCode).toBe(429);
    expect(res.end).toHaveBeenCalledWith(JSON.stringify({ error: 'too_many_streams', limit: 50 }));

    delete process.env.SSE_PER_ORG_LIMIT;
  });

  it('cleans up on client disconnect (res close event) and decrements the slot', async () => {
    const res = makeRes();
    await service.subscribe('run-789', 'org-abc', res);
    await flush();

    res.emit('close');
    await Promise.resolve();

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-789');
    expect(redis.removeListener).toHaveBeenCalled();
    expect(command.decr).toHaveBeenCalledWith('sse:conn:org-abc');
  });

  it('filters messages from other channels (wrong ch argument)', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-aaa', 'org-abc', res);
    await flush();

    redis.emit('message', 'kf:run:run-OTHER', JSON.stringify({ type: 'vertex-started', runId: 'run-OTHER' }));
    redis.emit('message', 'kf:run:run-aaa', JSON.stringify({ type: 'run-finished', runId: 'run-aaa' }));
    await promise;

    const writtenFrames = res._written as string[];
    expect(writtenFrames.every((f: string) => !f.includes('run-OTHER'))).toBe(true);
    expect(writtenFrames.some((f: string) => f.includes('run-finished'))).toBe(true);
  });

  it('does not double-cleanup on concurrent close and run-finished', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-dc', 'org-abc', res);
    await flush();

    redis.emit('message', 'kf:run:run-dc', JSON.stringify({ type: 'run-finished', runId: 'run-dc' }));
    res.emit('close');
    await promise;

    expect(redis.unsubscribe).toHaveBeenCalledTimes(1);
    expect(command.decr).toHaveBeenCalledTimes(1);
  });

  it('logs unparseable messages via KFLogger with channel + length only (LOW-3)', async () => {
    const { service: svc3, subscriber: sub3, logger } = await buildService();
    const res = makeRes();
    const promise = svc3.subscribe('run-bad', 'org-abc', res);
    await flush();

    sub3.emit('message', 'kf:run:run-bad', 'not-json{');
    // resolve via a follow-up valid run-finished
    sub3.emit('message', 'kf:run:run-bad', JSON.stringify({ type: 'run-finished', runId: 'run-bad' }));
    await promise;

    expect(logger.warn).toHaveBeenCalledWith('Unparseable SSE message', expect.objectContaining({
      channel: 'kf:run:run-bad',
      byteLength: 'not-json{'.length,
    }));
    // raw body never logged
    const loggedArgs = logger.warn.mock.calls.flat();
    expect(JSON.stringify(loggedArgs)).not.toContain('not-json{');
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
    await service.subscribe('run-hb', 'org-abc', res);

    // No heartbeat written before the interval elapses.
    expect((res._written as string[]).some((f) => f.startsWith(':'))).toBe(false);

    jest.advanceTimersByTime(15000);
    expect((res._written as string[]).some((f) => f === ': heartbeat\n\n')).toBe(true);

    // Fires again on the next tick (it is an interval, not a one-shot).
    const countAfterFirst = (res._written as string[]).filter((f) => f === ': heartbeat\n\n').length;
    jest.advanceTimersByTime(15000);
    const countAfterSecond = (res._written as string[]).filter((f) => f === ': heartbeat\n\n').length;
    expect(countAfterSecond).toBe(countAfterFirst + 1);
  });

  it('clears the heartbeat interval on cleanup (no writes after client close)', async () => {
    const clearIntervalSpy = jest.spyOn(global, 'clearInterval');
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-hb2', 'org-abc', res);

    res.emit('close'); // client disconnects → cleanup
    await Promise.resolve();

    expect(clearIntervalSpy).toHaveBeenCalled();

    // No heartbeat is written after cleanup even when the interval would have fired.
    const before = (res._written as string[]).length;
    jest.advanceTimersByTime(60000);
    expect((res._written as string[]).length).toBe(before);
  });

  it('reaps an idle connection after the idle timeout (cleanup + decr)', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000'; // 10 min
    const { service, subscriber, command } = await buildService();
    const res = makeRes();
    await service.subscribe('run-idle', 'org-abc', res);

    jest.advanceTimersByTime(600000);
    await Promise.resolve();

    expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-idle');
    expect(command.decr).toHaveBeenCalledWith('sse:conn:org-abc');
    expect(res.end).toHaveBeenCalled();
  });

  it('an incoming run event resets the idle timer (active connection is not reaped)', async () => {
    process.env.SSE_IDLE_TIMEOUT_MS = '600000';
    const { service, subscriber } = await buildService();
    const res = makeRes();
    await service.subscribe('run-active', 'org-abc', res);

    // Just before the deadline, a run event arrives → resets the idle timer.
    jest.advanceTimersByTime(599000);
    subscriber.emit(
      'message',
      'kf:run:run-active',
      JSON.stringify({ type: 'vertex-started', runId: 'run-active' }),
    );

    // Advancing past the *original* deadline must NOT reap (timer was reset).
    jest.advanceTimersByTime(2000);
    await Promise.resolve();
    expect(res.end).not.toHaveBeenCalled();

    // But a full idle window with no events does reap.
    jest.advanceTimersByTime(600000);
    await Promise.resolve();
    expect(subscriber.unsubscribe).toHaveBeenCalledWith('kf:run:run-active');
  });

  it('clears the idle timer on cleanup', async () => {
    const clearTimeoutSpy = jest.spyOn(global, 'clearTimeout');
    const { service } = await buildService();
    const res = makeRes();
    await service.subscribe('run-ct', 'org-abc', res);

    res.emit('close');
    await Promise.resolve();
    expect(clearTimeoutSpy).toHaveBeenCalled();
  });
});
