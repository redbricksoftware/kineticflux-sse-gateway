import { Inject, Injectable } from '@nestjs/common';
import type { Response } from 'express';
import type { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { runEventsChannel } from '../constants.js';

export const SUBSCRIBER_REDIS = 'SUBSCRIBER_REDIS';
/** Separate Redis connection for INCR/DECR — a connection in subscribe mode cannot issue normal commands. */
export const COMMAND_REDIS = 'COMMAND_REDIS';

@Injectable()
export class SseFanoutService {
  private readonly perOrgLimit = Number(process.env.SSE_PER_ORG_LIMIT ?? 50);

  constructor(
    @Inject(SUBSCRIBER_REDIS) private readonly subscriber: Redis,
    @Inject(COMMAND_REDIS) private readonly command: Redis,
    private readonly logger: KFLogger,
  ) {}

  async subscribe(runId: string, orgId: string, res: Response): Promise<void> {
    const slotKey = `sse:conn:${orgId}`;
    const current = await this.command.incr(slotKey);
    await this.command.expire(slotKey, 60 * 60); // safety reaper if a disconnect is missed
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
    res.flushHeaders();

    const channel = runEventsChannel(runId);
    let cleaned = false;

    const cleanup = (): void => {
      if (cleaned) return;
      cleaned = true;
      this.subscriber.removeListener('message', handler);
      void this.subscriber.unsubscribe(channel);
      void this.command.decr(slotKey);
      if (!res.writableEnded) res.end();
    };

    const handler = (ch: string, message: string): void => {
      if (ch !== channel) return;
      try {
        const parsed = JSON.parse(message) as { type: string; runId: string };
        if (parsed.runId !== runId) return;
        const safeType = String(parsed.type).replace(/[\r\n]/g, '');
        const safeData = message.replace(/\r?\n/g, '\ndata: '); // multi-line SSE encoding preserves JSON
        res.write(`event: ${safeType}\ndata: ${safeData}\n\n`);
        if (parsed.type === 'run-finished') {
          cleanup();
        }
      } catch {
        this.logger.warn('Unparseable SSE message', { channel, byteLength: message.length });
      }
    };

    this.subscriber.on('message', handler);
    await this.subscriber.subscribe(channel);

    res.on('close', cleanup);
  }
}
