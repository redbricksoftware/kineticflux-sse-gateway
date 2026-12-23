import type { Redis } from 'ioredis';
import { RedisLifecycle, buildRedisOptions } from './redisClients.provider.js';

/** Typed Redis mock — only the surface RedisLifecycle touches. */
type RedisMock = Pick<Redis, 'quit' | 'disconnect'> & { quit: jest.Mock; disconnect: jest.Mock };

function makeRedisMock(): RedisMock {
  return { quit: jest.fn().mockResolvedValue('OK'), disconnect: jest.fn() };
}

describe('buildRedisOptions (SSE-PERF-004: command client must fail fast during a Redis outage)', () => {
  afterEach(() => {
    delete process.env.SSE_REDIS_COMMAND_TIMEOUT_MS;
  });

  it('gives the COMMAND client a finite maxRetriesPerRequest and a commandTimeout so commands cannot hang forever', () => {
    const opts = buildRedisOptions('command');
    expect(typeof opts.maxRetriesPerRequest).toBe('number');
    expect(opts.maxRetriesPerRequest).toBeGreaterThan(0);
    expect(typeof opts.commandTimeout).toBe('number');
    expect(opts.commandTimeout).toBeGreaterThan(0);
  });

  it('honours SSE_REDIS_COMMAND_TIMEOUT_MS for the command client', () => {
    process.env.SSE_REDIS_COMMAND_TIMEOUT_MS = '2500';
    expect(buildRedisOptions('command').commandTimeout).toBe(2500);
  });

  it('keeps the SUBSCRIBER client lenient (maxRetriesPerRequest: null) so it survives long reconnects for auto-resubscribe', () => {
    const opts = buildRedisOptions('subscriber');
    expect(opts.maxRetriesPerRequest).toBeNull();
    // No hard per-command deadline on the subscriber — SUBSCRIBE is long-lived.
    expect(opts.commandTimeout).toBeUndefined();
  });
});

describe('RedisLifecycle', () => {
  it('quits BOTH clients on onApplicationShutdown', async () => {
    const sub = makeRedisMock();
    const cmd = makeRedisMock();
    const lifecycle = new RedisLifecycle(sub as unknown as Redis, cmd as unknown as Redis);

    await lifecycle.onApplicationShutdown();

    expect(sub.quit).toHaveBeenCalledTimes(1);
    expect(cmd.quit).toHaveBeenCalledTimes(1);
  });

  it('still resolves and quits the other client when one quit() rejects', async () => {
    const sub = makeRedisMock();
    sub.quit.mockRejectedValue(new Error('down'));
    const cmd = makeRedisMock();
    const lifecycle = new RedisLifecycle(sub as unknown as Redis, cmd as unknown as Redis);

    await expect(lifecycle.onApplicationShutdown()).resolves.toBeUndefined();
    expect(sub.quit).toHaveBeenCalledTimes(1);
    expect(cmd.quit).toHaveBeenCalledTimes(1);
  });

  it('does not wait for a client that has no connection to say goodbye on', async () => {
    jest.useFakeTimers();
    const sub = makeRedisMock();
    sub.quit.mockReturnValue(new Promise(() => undefined));
    const cmd = makeRedisMock();

    const left = new RedisLifecycle(sub as unknown as Redis, cmd as unknown as Redis).onApplicationShutdown();
    await jest.advanceTimersByTimeAsync(2_000);
    await expect(left).resolves.toBeUndefined();
    expect(sub.disconnect).toHaveBeenCalled();
    jest.useRealTimers();
  });
});
