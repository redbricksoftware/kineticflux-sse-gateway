import { type Provider, type OnModuleDestroy } from '@nestjs/common';
import { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { SUBSCRIBER_REDIS, COMMAND_REDIS } from './tokens.js';

function makeClient(role: string, logger: KFLogger): Redis {
  const url = process.env.STREAM_REDIS_URL ?? process.env.REDIS_URL ?? 'redis://localhost:6379';
  const client = new Redis(url, { maxRetriesPerRequest: null, lazyConnect: false });
  client.on('error', (err) => logger.warn(`Redis ${role} error`, { err })); // observe, never crash
  // SSE-GW-14: Emit a WARN on reconnect so event gaps are observable in logs/metrics.
  // ioredis auto-resubscribes dynamically-added SUBSCRIBE channels on reconnect
  // (via autoResendUnfulfilledCommands=true default), so the channel set is restored
  // without manual re-subscription. Events published DURING the reconnect window are
  // still lost (fire-and-forget pub/sub) — see SSE-GW-2 for the gap and mitigation.
  client.on('reconnecting', () => {
    logger.warn(`Redis ${role} reconnecting — events published during reconnect window will be lost (see SSE-GW-2)`, { client: role });
  });
  client.on('ready', () => {
    logger.log(`Redis ${role} ready (re-subscriptions auto-applied by ioredis)`, { client: role });
  });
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
