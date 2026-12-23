import { randomUUID } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { Redis } from 'ioredis';
import type { Response } from 'express';
import type { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { SseFanoutService } from './sseFanout.service.js';
import { OrgSlotAccountingService } from './orgSlotAccounting.service.js';
import { buildRedisOptions } from '../redis/redisClients.provider.js';
import { runEventsChannel } from '../constants.js';

// SSE-TEST-008: real ioredis SUBSCRIBE/publish/UNSUBSCRIBE lifecycle — the
// cross-process contract the unit specs only exercise against an EventEmitter
// mock. Tag-gated: runs ONLY with RUN_REDIS_INTEGRATION set + a reachable Redis
// (the docker dev stack), and is skipped in the default unit run/CI so it never
// tries to connect. Point it at the dev stack: RUN_REDIS_INTEGRATION=1 REDIS_URL=redis://localhost:6379 npm test.
const describeIfRedis = process.env.RUN_REDIS_INTEGRATION ? describe : describe.skip;

interface MinimalRes {
  statusCode: number;
  writableEnded: boolean;
  destroyed: boolean;
  setHeader: jest.Mock;
  flushHeaders: jest.Mock;
  write: jest.Mock;
  end: jest.Mock;
  on: (e: string, cb: (...a: unknown[]) => void) => EventEmitter;
  once: (e: string, cb: (...a: unknown[]) => void) => EventEmitter;
  emit: (e: string, ...a: unknown[]) => boolean;
  _written: string[];
}
function makeRes(): MinimalRes {
  const written: string[] = [];
  const em = new EventEmitter();
  const obj: MinimalRes = {
    statusCode: 200,
    writableEnded: false,
    destroyed: false,
    setHeader: jest.fn(),
    flushHeaders: jest.fn(),
    write: jest.fn((c: string) => {
      written.push(String(c));
      return true;
    }),
    end: jest.fn(() => {
      obj.writableEnded = true;
      em.emit('close');
    }),
    on: (e, cb) => em.on(e, cb),
    once: (e, cb) => em.once(e, cb),
    emit: (e, ...a) => em.emit(e, ...a),
    _written: written,
  };
  return obj;
}
const delay = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
const noopLogger = new KFLoggerMock() as unknown as KFLogger;

describeIfRedis('SseFanoutService ⇄ real Redis pub/sub (SSE-TEST-008)', () => {
  const url = process.env.REDIS_URL ?? 'redis://localhost:6379';
  let subscriber: Redis;
  let publisher: Redis;
  let service: SseFanoutService;

  beforeAll(() => {
    subscriber = new Redis(url, buildRedisOptions('subscriber'));
    publisher = new Redis(url, buildRedisOptions('command'));
    const slots = new OrgSlotAccountingService(publisher, noopLogger);
    service = new SseFanoutService(subscriber, slots, noopLogger);
    service.onModuleInit();
  });

  afterAll(async () => {
    await Promise.allSettled([subscriber.quit(), publisher.quit()]);
  });

  it('delivers a published frame to the subscriber and tears down on run-finished', async () => {
    const runId = `it-${randomUUID()}`;
    const orgId = `org-${randomUUID()}`;
    const res = makeRes();

    await service.subscribe(runId, orgId, res as unknown as Response, Infinity);
    await delay(100); // let SUBSCRIBE register on the server

    await publisher.publish(runEventsChannel(runId), JSON.stringify({ type: 'vertex-started', runId }));
    await delay(100);
    expect(res._written.some((f) => f.includes('vertex-started'))).toBe(true);

    await publisher.publish(runEventsChannel(runId), JSON.stringify({ type: 'run-finished', runId }));
    await delay(100);
    expect(res.end).toHaveBeenCalled();

    // The per-org live-connection ZSET entry is released after run-finished cleanup.
    const remaining = await publisher.zcard(`sse:live:${orgId}`);
    expect(remaining).toBe(0);
  });
});
