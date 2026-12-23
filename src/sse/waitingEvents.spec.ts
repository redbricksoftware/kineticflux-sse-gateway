import { EventEmitter } from 'node:events';
import { type AddressInfo, connect, type Socket } from 'node:net';
import { createServer, type Server } from 'node:http';
import type { Response } from 'express';
import type { Redis } from 'ioredis';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import type { KFLogger } from '@kineticflux/logger';
import type { OrgSlotAccountingService } from './orgSlotAccounting.service.js';
import { SseFanoutService } from './sseFanout.service.js';
import { WaitingEvents } from './waitingEvents.js';

const MB = 1024 * 1024;

/** The service behind a real HTTP server. The path of a request is the id of the run. */
describe('what waits for the viewers (sse-gateway-004-04)', () => {
  let redis: EventEmitter;
  let service: SseFanoutService;
  let logger: KFLoggerMock;
  let server: Server;
  let viewers: Socket[];
  let subscribed: number;

  const waitUntil = async (what: string, isSo: () => boolean): Promise<void> => {
    for (const end = Date.now() + 20_000; !isSo();) {
      if (Date.now() > end) throw new Error(`not in time: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  };
  const waiting = (): number => (service as unknown as { waiting: WaitingEvents }).waiting.bytes;
  const cutOff = (): number => logger.calls.filter((c) => c.level === 'warn').length;
  const publish = (run: string, bytes: number, type = 'log'): boolean => redis.emit('message', `kf:run:${run}`, JSON.stringify({ type, runId: run, message: 'x'.repeat(bytes) }));

  /** A viewer that reads counts what it gets. One that does not reads only the beginning. */
  const view = async (run: string, reads: boolean): Promise<{ socket: Socket; bytes: number }> => {
    const viewer = { socket: connect((server.address() as AddressInfo).port, '127.0.0.1'), bytes: 0 };
    viewers.push(viewer.socket);
    viewer.socket.on('error', () => {});
    viewer.socket.write(`GET /${run} HTTP/1.1\r\nHost: x\r\n\r\n`);
    await new Promise((resolve) => viewer.socket.once('data', resolve));
    if (reads) viewer.socket.on('data', (chunk: Buffer) => (viewer.bytes += chunk.length));
    else viewer.socket.pause();
    return viewer;
  };

  beforeEach(async () => {
    redis = Object.assign(new EventEmitter(), { subscribe: () => Promise.resolve(1), unsubscribe: () => Promise.resolve(0) });
    logger = new KFLoggerMock();
    viewers = [];
    subscribed = 0;
    const slots = { admit: () => Promise.resolve({ admitted: true, count: 1 }), touch: () => Promise.resolve(), release: () => Promise.resolve() };
    service = new SseFanoutService(redis as unknown as Redis, slots as unknown as OrgSlotAccountingService, logger as unknown as KFLogger);
    service.onModuleInit();
    server = createServer((req, res) => void service.subscribe(req.url!.slice(1), 'org', res as unknown as Response, Date.now() + 600_000).then(() => (subscribed += 1)));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', 1_000, resolve));
  });
  afterEach(async () => {
    viewers.forEach((socket) => socket.destroy());
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('500 viewers that read all get two large events and a small one, and nobody is cut off', async () => {
    const all = await Promise.all(Array.from({ length: 500 }, () => view('r1', true)));
    await waitUntil('all subscribed', () => subscribed === 500);
    publish('r1', MB);
    publish('r1', MB);
    // It waits once, and not 500 times.
    expect(waiting()).toBeGreaterThan(2 * MB);
    expect(waiting()).toBeLessThan(3 * MB);
    publish('r1', 10);
    await waitUntil('all events', () => all.every((v) => v.bytes > 2 * MB));
    expect(cutOff()).toBe(0);
    await waitUntil('nothing waits', () => waiting() === 0);
  }, 60_000);

  it('cuts off the one with the most when too much waits, and forgets what waited for those who are gone', async () => {
    const [far, near] = [await view('r1', false), await view('r2', false)];
    await waitUntil('both subscribed', () => subscribed === 2);
    const farClosed = new Promise((resolve) => far.socket.once('close', resolve));
    publish('r2', 20 * MB);
    for (let i = 0; i < 3; i++) publish('r1', 20 * MB);
    expect(cutOff()).toBe(0);
    publish('r2', 10);
    expect(cutOff()).toBe(1);
    expect(waiting()).toBeLessThan(21 * MB);
    far.socket.resume();
    await farClosed;
    near.socket.destroy();
    await waitUntil('nothing waits', () => waiting() === 0);
    expect((service as unknown as { behind: Set<unknown> }).behind.size).toBe(0);
  }, 60_000);

  it('counts what an ended stream still has to hand over, and gives it up first when it has the most', async () => {
    await view('r1', false);
    await view('r2', false);
    await waitUntil('both subscribed', () => subscribed === 2);
    publish('r1', 40 * MB);
    publish('r1', 10, 'run-finished');
    expect(waiting()).toBeGreaterThan(40 * MB);
    publish('r2', 30 * MB);
    expect(cutOff()).toBe(0);
    publish('r2', 10);
    expect(cutOff()).toBe(1);
    expect(waiting()).toBeLessThan(31 * MB);
  }, 60_000);
});

describe('WaitingEvents', () => {
  it('counts a chunk from the first who waits to the last, however often one lets go', () => {
    const waiting = new WaitingEvents();
    const [a, b] = [Buffer.alloc(10), Buffer.alloc(5)];
    const [first, second, other] = [waiting.hold(a), waiting.hold(a), waiting.hold(b)];
    expect(waiting.bytes).toBe(15);
    first();
    first();
    expect(waiting.bytes).toBe(15);
    second();
    expect(waiting.bytes).toBe(5);
    other();
    expect(waiting.bytes).toBe(0);
  });
});
