import { Test, TestingModule } from '@nestjs/testing';
import { EventEmitter } from 'events';
import { SseFanoutService, SUBSCRIBER_REDIS } from './sseFanout.service';
import { runEventsChannel, RUN_EVENTS_CHANNEL_PREFIX } from '../constants';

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

describe('SseFanoutService', () => {
  let service: SseFanoutService;
  let redis: ReturnType<typeof makeRedis>;

  beforeEach(async () => {
    redis = makeRedis();
    const module: TestingModule = await Test.createTestingModule({
      providers: [
        SseFanoutService,
        { provide: SUBSCRIBER_REDIS, useValue: redis },
      ],
    }).compile();
    service = module.get(SseFanoutService);
  });

  it('subscribes to the correct channel and writes SSE frames for incoming messages', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-123', 'org-abc', res);

    // Simulate message on the channel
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
    redis.emit('message', runEventsChannel(runId), JSON.stringify({ type: 'run-finished', runId }));
    await promise;
    expect(redis.subscribe).toHaveBeenCalledWith(runEventsChannel(runId));
    expect(runEventsChannel(runId)).toBe(`${RUN_EVENTS_CHANNEL_PREFIX}${runId}`);
  });

  it('strips CR/LF from the event type before writing the SSE frame (MEDIUM-5)', async () => {
    const res = makeRes();
    const runId = 'run-evil';
    const promise = service.subscribe(runId, 'org-abc', res);

    // A buggy/compromised publisher embeds a newline + synthetic SSE field in `type`.
    const evil = JSON.stringify({ type: 'run-finished\ndata: injected', runId });
    redis.emit('message', runEventsChannel(runId), evil);

    await promise;

    const frame = (res._written as string[]).join('');
    // CR/LF stripped from type → no injected standalone field, type collapsed.
    expect(frame).toContain('event: run-finisheddata: injected');
    expect(frame).not.toMatch(/event: run-finished\ndata: injected/);
  });

  it('unsubscribes and ends response on run-finished event', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-456', 'org-abc', res);

    redis.emit('message', 'kf:run:run-456', JSON.stringify({ type: 'run-finished', runId: 'run-456' }));

    await promise;

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-456');
    expect(res.end).toHaveBeenCalled();
  });

  it('enforces per-org connection limit and returns 429', async () => {
    // Fill up the limit
    process.env.SSE_PER_ORG_LIMIT = '2';
    // Re-create service with env set
    const redis2 = makeRedis();
    const module2 = await Test.createTestingModule({
      providers: [
        SseFanoutService,
        { provide: SUBSCRIBER_REDIS, useValue: redis2 },
      ],
    }).compile();
    const svc2 = module2.get(SseFanoutService);

    const res1 = makeRes();
    const res2 = makeRes();
    const res3 = makeRes();

    // First two succeed (don't resolve until run-finished or close)
    void svc2.subscribe('run-1', 'org-limit', res1);
    void svc2.subscribe('run-2', 'org-limit', res2);

    // Third hits limit
    await svc2.subscribe('run-3', 'org-limit', res3);

    expect(res3.statusCode).toBe(429);
    expect(res3.end).toHaveBeenCalledWith(JSON.stringify({ error: 'too_many_streams', limit: 2 }));

    delete process.env.SSE_PER_ORG_LIMIT;
  });

  it('cleans up on client disconnect (res close event)', async () => {
    const res = makeRes();
    await service.subscribe('run-789', 'org-abc', res);

    // Simulate client disconnect after subscribe resolves
    res.emit('close');
    // Allow synchronous cleanup to run
    await Promise.resolve();

    expect(redis.unsubscribe).toHaveBeenCalledWith('kf:run:run-789');
    expect(redis.removeListener).toHaveBeenCalled();
  });

  it('filters messages from other channels (wrong ch argument)', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-aaa', 'org-abc', res);

    // Message on a different channel — should be ignored
    redis.emit('message', 'kf:run:run-OTHER', JSON.stringify({ type: 'vertex-started', runId: 'run-OTHER' }));
    // Now send run-finished on the correct channel to resolve
    redis.emit('message', 'kf:run:run-aaa', JSON.stringify({ type: 'run-finished', runId: 'run-aaa' }));

    await promise;

    const writtenFrames = res._written as string[];
    expect(writtenFrames.every((f: string) => !f.includes('run-OTHER'))).toBe(true);
    expect(writtenFrames.some((f: string) => f.includes('run-finished'))).toBe(true);
  });

  it('decrements org connection count on cleanup', async () => {
    const res = makeRes();
    await service.subscribe('run-cnt', 'org-cnt', res);

    // Close connection
    res.emit('close');
    await Promise.resolve();

    // Now another connection for same org should not be at limit (count was decremented)
    const res2 = makeRes();
    await service.subscribe('run-cnt2', 'org-cnt', res2);
    expect(res2.statusCode).not.toBe(429);
  });

  it('does not double-cleanup on concurrent close and run-finished', async () => {
    const res = makeRes();
    const promise = service.subscribe('run-dc', 'org-abc', res);

    redis.emit('message', 'kf:run:run-dc', JSON.stringify({ type: 'run-finished', runId: 'run-dc' }));
    res.emit('close');

    await promise;

    // unsubscribe should only be called once (idempotent guard)
    expect(redis.unsubscribe).toHaveBeenCalledTimes(1);
  });
});
