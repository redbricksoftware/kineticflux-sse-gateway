import { type Provider, type OnApplicationShutdown } from '@nestjs/common';
import { Redis, type RedisOptions } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { parseNumericEnv } from '../bootValidation.js';
import { SUBSCRIBER_REDIS, COMMAND_REDIS } from './tokens.js';

/** ioredis client roles. */
export type RedisRole = 'subscriber' | 'command';

/**
 * SSE-PERF-004: per-role ioredis options.
 *
 * The COMMAND client backs admission (OrgSlotAccountingService), slot release,
 * and the /ready PING. With the old `maxRetriesPerRequest: null` + default
 * offline queue, every command sat in an unbounded in-memory queue FOREVER
 * during a Redis outage — admission hung pre-headers, /ready never returned its
 * 503, and the queue grew without bound. Give the command client:
 *   - a FINITE `maxRetriesPerRequest`, so a command queued during an outage is
 *     flushed with an error after N reconnect attempts instead of waiting
 *     forever (admission then fail-opens, /ready then throws its 503); and
 *   - a `commandTimeout` (SSE_REDIS_COMMAND_TIMEOUT_MS, default 5s) as a hard
 *     per-command deadline once a command is in flight.
 *
 * The SUBSCRIBER client keeps `maxRetriesPerRequest: null` and no commandTimeout:
 * SUBSCRIBE is long-lived and must survive extended reconnects so ioredis can
 * auto-resubscribe the channel set (SSE-GW-14).
 *
 * SSE_REDIS_COMMAND_TIMEOUT_MS is read via the shared `parseNumericEnv` helper
 * (class-expansion of SSE-SEC-005) so a typo'd value fails boot via
 * `validateBootEnv` rather than silently falling back to the default — this
 * function previously re-implemented the same finite/positive fallback inline.
 */
export function buildRedisOptions(role: RedisRole): RedisOptions {
  if (role === 'subscriber') {
    return { maxRetriesPerRequest: null, lazyConnect: false };
  }
  return {
    maxRetriesPerRequest: 3,
    commandTimeout: parseNumericEnv('SSE_REDIS_COMMAND_TIMEOUT_MS', 5000),
    lazyConnect: false,
  };
}

function makeClient(role: RedisRole, logger: KFLogger): Redis {
  const url = process.env.STREAM_REDIS_URL ?? process.env.REDIS_URL ?? 'redis://localhost:6379';
  const client = new Redis(url, buildRedisOptions(role));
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

/** How long a client may take to say goodbye. An outage must not hold up the shutdown. */
const QUIT_TIMEOUT_MS = 2_000;

/**
 * Leaves Redis when everything else has ended. Not in `onModuleDestroy`: Nest runs that
 * before `beforeApplicationShutdown`, in which streams still get events and give their
 * slots back (sse-gateway-002-01, sse-gateway-003-02, sse-gateway-004-01).
 */
export class RedisLifecycle implements OnApplicationShutdown {
  constructor(
    private readonly sub: Redis,
    private readonly cmd: Redis,
  ) {}

  async onApplicationShutdown(): Promise<void> {
    await Promise.all([this.sub, this.cmd].map((client) => this.leave(client)));
  }

  private async leave(client: Redis): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    // Without a connection, QUIT would wait for the next one.
    const late = new Promise((resolve) => (timer = setTimeout(resolve, QUIT_TIMEOUT_MS)));
    await Promise.race([client.quit().catch(() => undefined), late]);
    clearTimeout(timer);
    client.disconnect();
  }
}
