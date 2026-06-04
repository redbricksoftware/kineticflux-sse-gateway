import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import type { Response } from 'express';
import type { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { runEventsChannel } from '../constants.js';
import { SUBSCRIBER_REDIS, COMMAND_REDIS } from '../redis/tokens.js';

type Writer = (channel: string, message: string) => void;

/**
 * Extract the numeric result from the first slot of a multi().exec() result (incr).
 * Guards the per-command error slot: a non-null error (or a null exec result) is
 * treated as 0 so the connection is allowed rather than wrongly 429'd on a Redis hiccup.
 */
function extractIncrResult(execResult: [error: Error | null, result: unknown][] | null): number {
  const entry = execResult?.[0];
  if (!entry || entry[0] !== null) return 0;
  return Number(entry[1] ?? 0);
}

@Injectable()
export class SseFanoutService implements OnModuleInit {
  private readonly perOrgLimit = Number(process.env.SSE_PER_ORG_LIMIT ?? 50);
  // SECURITY/RELIABILITY (audit HIGH: dead-connection reaping). A SSE comment
  // heartbeat keeps reverse-proxies from closing idle connections and lets the
  // client detect a dead stream; the idle timeout reclaims a per-org slot when
  // the run-finished event is missed (Redis pub/sub is fire-and-forget — a
  // gateway restart between publish and subscribe drops it), which otherwise
  // leaks the slot until the 1h INCR-key expiry and can exhaust the org's cap.
  private readonly heartbeatMs = Number(process.env.SSE_HEARTBEAT_MS ?? 15_000);
  private readonly idleTimeoutMs = Number(process.env.SSE_IDLE_TIMEOUT_MS ?? 10 * 60 * 1000);

  /** channel -> set of per-connection writers. Exactly one Redis SUBSCRIBE per channel. */
  private readonly channels = new Map<string, Set<Writer>>();

  constructor(
    @Inject(SUBSCRIBER_REDIS) private readonly subscriber: Redis,
    @Inject(COMMAND_REDIS) private readonly command: Redis,
    private readonly logger: KFLogger,
  ) {}

  onModuleInit(): void {
    // SSE-2: exactly ONE 'message' listener for the whole gateway; dispatch by channel.
    this.subscriber.on('message', (ch: string, message: string) => {
      const set = this.channels.get(ch);
      if (!set) return;
      for (const writer of set) writer(ch, message);
    });
  }

  async subscribe(runId: string, orgId: string, res: Response): Promise<void> {
    const slotKey = `sse:conn:${orgId}`;
    // SSE-4: atomic incr + ttl in one round trip so a key can never end up without an expiry.
    const execResult = await this.command
      .multi()
      .incr(slotKey)
      .expire(slotKey, 60 * 60)
      .exec();
    const current = extractIncrResult(execResult);
    if (current > this.perOrgLimit) {
      await this.command.decr(slotKey);
      res.statusCode = 429;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'too_many_streams', limit: this.perOrgLimit }));
      return;
    }

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no'); // stop nginx/proxies buffering SSE frames
    res.flushHeaders();
    res.write('retry: 5000\n\n'); // client reconnect cadence hint

    const channel = runEventsChannel(runId);
    let cleaned = false;
    let idleTimer: ReturnType<typeof setTimeout> | undefined; // SSE-6: declared up front
    // Boxed so the cleanup closure can reference the interval handle before setInterval is called.
    const hb: { timer?: ReturnType<typeof setInterval> } = {};

    // SSE-GW-1: Register close/error handlers HERE — before any await — so a client
    // that disconnects during `await subscriber.subscribe(channel)` still triggers
    // cleanup(). cleanup() is idempotent (cleaned guard) and safe to call before the
    // writer is added to the set (set?.delete is a no-op on a missing/empty set).
    // `error` is wired alongside `close` because an abrupt socket error may emit
    // `error` without a subsequent `close` in some Node/Express configurations.
    res.on('close', () => void cleanup());
    res.on('error', () => void cleanup());

    const resetIdleTimer = (): void => {
      if (cleaned) return;
      if (idleTimer) clearTimeout(idleTimer);
      idleTimer = setTimeout(() => {
        this.logger.warn('SSE connection idle-timed-out; reaping', { channel });
        void cleanup();
      }, this.idleTimeoutMs);
    };

    const writer: Writer = (ch, message) => {
      if (ch !== channel) return; // defensive; dispatcher already keys by channel
      try {
        const parsed = JSON.parse(message) as { type: string; runId: string };
        if (parsed.runId !== runId) return;
        resetIdleTimer(); // a real run event keeps the connection alive
        const safeType = String(parsed.type).replace(/[\r\n]/g, '');
        const safeData = message.replace(/\r?\n/g, '\ndata: '); // multi-line SSE encoding preserves JSON
        // No `id:` line is emitted — Redis pub/sub is fire-and-forget; Last-Event-ID
        // reconnect resume is not supported. Missed events during reconnects must be
        // reconciled via a run-status re-fetch on stream end. The web client performs
        // this reconciliation: on stream close/error it invalidates the run-status
        // query via queryClient.invalidateQueries, so the UI self-corrects within one
        // polling cycle. Implementing true resume (Redis Streams + XADD/XREAD with id:
        // frames) is tracked as a follow-up (see SSE-GW-2).
        if (!res.writableEnded) res.write(`event: ${safeType}\ndata: ${safeData}\n\n`); // SSE-5
        if (parsed.type === 'run-finished') void cleanup();
      } catch {
        this.logger.warn('Unparseable SSE message', { channel, byteLength: message.length });
      }
    };

    const cleanup = async (): Promise<void> => {
      if (cleaned) return;
      cleaned = true;
      if (hb.timer) clearInterval(hb.timer);
      if (idleTimer) clearTimeout(idleTimer);
      const set = this.channels.get(channel);
      set?.delete(writer);
      // Never reject: cleanup is fired via `void cleanup()` (close/finish/idle/error),
      // so a Redis hiccup must not surface as an unhandled rejection that crashes the process.
      try {
        if (set && set.size === 0) {
          // SSE-1: only UNSUBSCRIBE when the last writer leaves
          this.channels.delete(channel);
          await this.subscriber.unsubscribe(channel);
        }
        await this.command.decr(slotKey);
      } catch (err) {
        this.logger.error('SSE cleanup failed', { channel, err });
      }
      if (!res.writableEnded) res.end();
    };

    // Register writer; SUBSCRIBE only for the FIRST writer on this channel.
    let set = this.channels.get(channel);
    if (!set) {
      set = new Set<Writer>();
      this.channels.set(channel, set);
      set.add(writer);
      try {
        await this.subscriber.subscribe(channel);
      } catch (err) {
        // Roll back so a failed subscribe doesn't leak the slot or leave a phantom channel.
        this.logger.error('SSE subscribe failed', { channel, err });
        set.delete(writer);
        if (set.size === 0) this.channels.delete(channel);
        await this.command.decr(slotKey).catch(() => undefined);
        if (!res.writableEnded) res.end();
        return;
      }
    } else {
      set.add(writer);
    }

    // Heartbeat keeps the connection observable; a comment frame (`:` prefix) is
    // ignored by EventSource but proves liveness to the client and proxies.
    hb.timer = setInterval(() => {
      if (!res.writableEnded) res.write(': heartbeat\n\n');
    }, this.heartbeatMs);
    resetIdleTimer();
  }
}
