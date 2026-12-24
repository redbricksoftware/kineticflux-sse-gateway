import { Inject, Injectable } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { COMMAND_REDIS } from '../redis/tokens.js';
import { sseLiveConnectionsKey } from '../constants.js';
import { parseNumericEnv } from '../bootValidation.js';

/** Safety-net TTL on the whole per-org ZSET key: pure memory GC for an org that
 * goes fully idle (no admit/touch calls at all). It is NOT the correctness
 * mechanism — the per-member score-based staleness pruning in `admit()` is —
 * so a generous value is fine. */
const KEY_SAFETY_TTL_SECONDS = 60 * 60;

export interface AdmitResult {
  admitted: boolean;
  /** Resulting live-connection count on success; -1 when Redis was unreadable (fail-open). */
  count: number;
}

/**
 * SSE-PERF-001: per-org concurrent-SSE-connection accounting that self-heals
 * after a non-graceful gateway restart/crash, replacing the previous
 * persistent Redis INCR/DECR counter. That counter's DECR ran only in
 * cleanup(); a crash/SIGKILL (every routine deploy, given the gateway has no
 * forceCloseConnections — see SSE-PERF-003) lost the pending DECRs, and
 * because every new connection refreshed the key's 1h EXPIRE, an org with
 * ANY SSE activity within an hour never let the inflated count self-heal —
 * it only compounded across deploys until legitimate connections started
 * getting spurious 429 too_many_streams.
 *
 * Design: each live connection is a member of a per-org Redis ZSET
 * (`sse:live:<orgId>`), keyed by a random per-connection id, scored by the
 * epoch-ms of its last heartbeat.
 *   - `admit()` prunes members whose score is older than `staleAfterMs`
 *     (self-healing: a crashed instance's connections simply age out — no
 *     manual reconciliation process, and it works identically whether the
 *     gateway runs as one pod or a fleet sharing the same Redis, since the
 *     pruning happens as a side effect of the NEXT admission for that org
 *     from ANY pod), then adds the new connection id if under the cap.
 *   - `touch()` (called every heartbeat tick by SseFanoutService, the SAME
 *     cadence as the client-visible SSE heartbeat) refreshes the score, so a
 *     genuinely live connection never goes stale — only a dead one
 *     (crashed process, network partition) ages out, within `staleAfterMs`
 *     rather than the old design's up-to-1h non-self-healing window.
 *   - `release()` removes the connection id on clean disconnect. Because
 *     Redis ZREM of a specific member is idempotent (removing an
 *     already-absent member is a no-op, never goes negative), this also
 *     structurally rules out the double-decrement class of bug the old raw
 *     counter was exposed to (SSE-BUG-001 / SSE-SEC-003 / SSE-PERF-006).
 *
 * Fail-open on Redis errors (mirrors the pre-existing SSE-GW-8 posture): the
 * per-org cap is a best-effort resource-exhaustion control, not the security
 * boundary (the run↔org ownership gate and the SSE-ARCH-001 FLOW_READ check
 * are); a Redis hiccup must not block a legitimate stream.
 */
@Injectable()
export class OrgSlotAccountingService {
  private readonly perOrgLimit = parseNumericEnv('SSE_PER_ORG_LIMIT', 50);
  // Tolerate up to 2 missed heartbeats before treating a connection as dead.
  private readonly staleAfterMs = parseNumericEnv('SSE_HEARTBEAT_MS', 15_000) * 3;

  constructor(
    @Inject(COMMAND_REDIS) private readonly command: Redis,
    private readonly logger: KFLogger,
  ) {}

  async admit(orgId: string, connId: string): Promise<AdmitResult> {
    const key = sseLiveConnectionsKey(orgId);
    const now = Date.now();
    const staleBefore = now - this.staleAfterMs;
    try {
      const execResult = await this.command.multi().zremrangebyscore(key, '-inf', staleBefore).zadd(key, now, connId).zcard(key).expire(key, KEY_SAFETY_TTL_SECONDS).exec();
      const cardEntry = execResult?.[2];
      if (!cardEntry || cardEntry[0] !== null) {
        this.logger.warn('SSE per-org admission ZCARD returned error; rate-limit cap disabled for this connection', { orgId });
        return { admitted: true, count: -1 };
      }
      const count = Number(cardEntry[1] ?? 0);
      if (count > this.perOrgLimit) {
        await this.command.zrem(key, connId).catch(() => undefined);
        return { admitted: false, count: this.perOrgLimit };
      }
      return { admitted: true, count };
    } catch (err) {
      this.logger.warn('SSE per-org admission failed; rate-limit cap disabled for this connection', { orgId, err });
      return { admitted: true, count: -1 };
    }
  }

  /** Refresh this connection's liveness score. Never throws — a missed touch
   * just makes this connection age out `staleAfterMs` sooner than intended;
   * it must never crash or tear down an otherwise-healthy stream. */
  async touch(orgId: string, connId: string): Promise<void> {
    const key = sseLiveConnectionsKey(orgId);
    try {
      await this.command.multi().zadd(key, Date.now(), connId).expire(key, KEY_SAFETY_TTL_SECONDS).exec();
    } catch (err) {
      this.logger.warn('SSE live-connection heartbeat refresh failed', { orgId, err });
    }
  }

  /** Batch-refresh liveness scores across many orgs/connections in one Redis
   * pipeline round-trip instead of 1 MULTI/EXEC per live connection. */
  async touchBatch(entries: ReadonlyArray<readonly [orgId: string, connId: string]>): Promise<void> {
    if (entries.length === 0) return;
    const now = Date.now();
    const byOrg = new Map<string, string[]>();
    for (const [orgId, connId] of entries) {
      const list = byOrg.get(orgId);
      if (list) list.push(connId);
      else byOrg.set(orgId, [connId]);
    }
    try {
      const pipe = this.command.pipeline();
      for (const [orgId, connIds] of byOrg) {
        const key = sseLiveConnectionsKey(orgId);
        const args: (string | number)[] = [];
        for (const connId of connIds) args.push(now, connId);
        pipe.zadd(key, ...args);
        pipe.expire(key, KEY_SAFETY_TTL_SECONDS);
      }
      await pipe.exec();
    } catch (err) {
      this.logger.warn('SSE batched live-connection heartbeat refresh failed', { orgCount: byOrg.size, err });
    }
  }

  /** Remove this connection's slot. Idempotent (ZREM of an absent member is a
   * no-op) — safe to call more than once for the same connection. */
  async release(orgId: string, connId: string): Promise<void> {
    await this.command.zrem(sseLiveConnectionsKey(orgId), connId);
  }
}
