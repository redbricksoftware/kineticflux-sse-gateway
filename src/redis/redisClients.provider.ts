import { type Provider, type OnModuleDestroy } from '@nestjs/common';
import { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { SUBSCRIBER_REDIS, COMMAND_REDIS } from '../sse/sseFanout.service.js';

function makeClient(role: string, logger: KFLogger): Redis {
  const url = process.env.STREAM_REDIS_URL ?? process.env.REDIS_URL ?? 'redis://localhost:6379';
  const client = new Redis(url, { maxRetriesPerRequest: null, lazyConnect: false });
  client.on('error', (err) => logger.warn(`Redis ${role} error`, { err })); // observe, never crash
  return client;
}

export const redisProviders: Provider[] = [
  { provide: SUBSCRIBER_REDIS, inject: [KFLogger], useFactory: (l: KFLogger) => makeClient('subscriber', l) },
  { provide: COMMAND_REDIS, inject: [KFLogger], useFactory: (l: KFLogger) => makeClient('command', l) },
];

export class RedisLifecycle implements OnModuleDestroy {
  constructor(
    private readonly sub: Redis,
    private readonly cmd: Redis,
  ) {}

  async onModuleDestroy(): Promise<void> {
    await Promise.allSettled([this.sub.quit(), this.cmd.quit()]);
  }
}
