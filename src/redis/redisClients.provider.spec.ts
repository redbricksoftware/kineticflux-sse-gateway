import type { Redis } from 'ioredis';
import { RedisLifecycle } from './redisClients.provider.js';

/** Typed Redis mock — only the surface RedisLifecycle touches. */
type RedisMock = Pick<Redis, 'quit'> & { quit: jest.Mock };

function makeRedisMock(): RedisMock {
  return { quit: jest.fn().mockResolvedValue('OK') };
}

describe('RedisLifecycle', () => {
  it('quits BOTH clients on onModuleDestroy', async () => {
    const sub = makeRedisMock();
    const cmd = makeRedisMock();
    const lifecycle = new RedisLifecycle(sub as unknown as Redis, cmd as unknown as Redis);

    await lifecycle.onModuleDestroy();

    expect(sub.quit).toHaveBeenCalledTimes(1);
    expect(cmd.quit).toHaveBeenCalledTimes(1);
  });

  it('still resolves and quits the other client when one quit() rejects', async () => {
    const sub = makeRedisMock();
    sub.quit.mockRejectedValue(new Error('down'));
    const cmd = makeRedisMock();
    const lifecycle = new RedisLifecycle(sub as unknown as Redis, cmd as unknown as Redis);

    await expect(lifecycle.onModuleDestroy()).resolves.toBeUndefined();
    expect(sub.quit).toHaveBeenCalledTimes(1);
    expect(cmd.quit).toHaveBeenCalledTimes(1);
  });
});
