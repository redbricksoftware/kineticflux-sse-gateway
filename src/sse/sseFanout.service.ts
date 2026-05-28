import { Inject, Injectable, Logger } from '@nestjs/common';
import type { Response } from 'express';
import type Redis from 'ioredis';
import { runEventsChannel } from '../constants';

export const SUBSCRIBER_REDIS = 'SUBSCRIBER_REDIS';

@Injectable()
export class SseFanoutService {
  private readonly logger = new Logger(SseFanoutService.name);
  private readonly orgConnections = new Map<string, number>();
  private readonly perOrgLimit = Number(process.env.SSE_PER_ORG_LIMIT ?? 50);

  constructor(@Inject(SUBSCRIBER_REDIS) private readonly subscriber: Redis) {}

  async subscribe(runId: string, orgId: string, res: Response): Promise<void> {
    const current = this.orgConnections.get(orgId) ?? 0;
    if (current >= this.perOrgLimit) {
      res.statusCode = 429;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'too_many_streams', limit: this.perOrgLimit }));
      return;
    }
    this.orgConnections.set(orgId, current + 1);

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
      const next = (this.orgConnections.get(orgId) ?? 1) - 1;
      if (next <= 0) this.orgConnections.delete(orgId);
      else this.orgConnections.set(orgId, next);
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
        this.logger.warn(`Unparseable message on ${channel}: ${message}`);
      }
    };

    this.subscriber.on('message', handler);
    await this.subscriber.subscribe(channel);

    res.on('close', cleanup);
  }
}
