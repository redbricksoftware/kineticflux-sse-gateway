import { randomUUID } from 'node:crypto';
import { Inject, Injectable, OnModuleInit, type BeforeApplicationShutdown } from '@nestjs/common';
import type { Response } from 'express';
import type { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { runEventsChannel, RUN_FINISHED_EVENT_TYPE } from '../constants.js';
import { SUBSCRIBER_REDIS } from '../redis/tokens.js';
import { WaitingEvents } from './waitingEvents.js';
import { parseNumericEnv, DEFAULT_MAX_SESSION_MS } from '../bootValidation.js';
import { OrgSlotAccountingService } from './orgSlotAccounting.service.js';

/**
 * Pre-parsed per-message context passed from the dispatcher to every writer.
 * Parsed and encoded ONCE per published message (SSE-GW-3) rather than once
 * per writer, so fan-out to N concurrent viewers costs one JSON.parse + one
 * frame build regardless of viewer count.
 */
interface ParsedFrame {
  /** The raw runId from the payload (used for the per-writer guard). */
  msgRunId: string;
  /** Pre-sanitised event type (CR/LF stripped, fallback 'message'). */
  safeType: string;
  /** Prebuilt SSE frame ready to write. One buffer for all viewers: a text would be copied for each. */
  frame: Buffer;
  /** True when this is the run-finished sentinel (triggers cleanup). */
  isFinished: boolean;
}

/**
 * Marks a first-writer SUBSCRIBE abandoned at its deadline (SSE-BUG-002 part 2), so the
 * rollback path can distinguish a wedged subscriber from a Redis-reported failure.
 */
class SubscribeTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Redis SUBSCRIBE did not settle within ${timeoutMs}ms`);
    this.name = 'SubscribeTimeoutError';
  }
}

type WriteFn = (ch: string, pf: ParsedFrame) => void;
interface ConnEntry {
  /** Deliver a dispatched frame to this connection. */
  write: WriteFn;
  /**
   * RES-SSE-3/RES-SSE-4: deliver a pre-built, out-of-band gateway-level SSE
   * frame to THIS connection, bypassing the per-channel/per-runId filtering
   * `write` applies (a gateway event carries no channel or runId — see
   * `broadcastGatewayEvent`). Backpressure-aware, same as `write`.
   */
  writeRaw: (frame: Buffer) => void;
  /** Tear down THIS connection (idempotent — routes to its own cleanup()). */
  fail: () => void;
  /** Bytes that this client has not taken yet. */
  waiting: () => number;
  /** Ends the stream of a client that is too far behind, and gives its memory back. */
  cutOff: () => void;
}

/**
 * A client is cut off when it has had more than this waiting for it, and has not caught up
 * for `MAX_BEHIND_MS`. The size alone says nothing: one event can be larger than that (the
 * result of an agent's tool has no limit), and is waiting for a moment for a fast client too.
 */
const MAX_BACKLOG_BYTES = 1024 * 1024;
const MAX_BEHIND_MS = 30_000;
/**
 * What may wait in memory for all clients together, where an event counts once, however many
 * wait for it. Beyond it, the client with the most is cut off.
 */
const MAX_TOTAL_BACKLOG_BYTES = 64 * 1024 * 1024;
const HEARTBEAT = Buffer.from(': heartbeat\n\n');
/** How long an ended response may take to hand over what is left of it. */
const FLUSH_TIMEOUT_MS = 30_000;

@Injectable()
export class SseFanoutService implements OnModuleInit, BeforeApplicationShutdown {
  // NOTE: this service does NOT hold its own SSE_PER_ORG_LIMIT copy. The per-org
  // admission decision AND the 429-body count are owned SOLELY by
  // OrgSlotAccountingService.admit() (which reads SSE_PER_ORG_LIMIT and returns the
  // enforced `count`). A prior local `perOrgLimit` field here was dead — read
  // nowhere — and a second env copy that could silently diverge from admit()'s; it
  // was removed (2026-08-14-ssefanoutser-1-1). See the 429 branch in subscribe().
  // SECURITY/RELIABILITY (audit HIGH: dead-connection reaping). A SSE comment
  // heartbeat keeps reverse-proxies from closing idle connections and lets the
  // client detect a dead stream; the idle timeout reclaims a per-org slot when
  // the run-finished event is missed (Redis pub/sub is fire-and-forget — a
  // gateway restart between publish and subscribe drops it), which otherwise
  // leaks the slot until the connection is pruned as stale and can exhaust the
  // org's cap in the meantime (see OrgSlotAccountingService, SSE-PERF-001).
  private readonly heartbeatMs = parseNumericEnv('SSE_HEARTBEAT_MS', 15_000);
  private readonly idleTimeoutMs = parseNumericEnv('SSE_IDLE_TIMEOUT_MS', 10 * 60 * 1000);
  // SSE-SEC-001 Part A: an ABSOLUTE per-session ceiling (never reset by activity).
  // At the cap, or when the token expires if that is sooner (sse-gateway-001-01), the
  // stream closes and web opens a new one, re-running the full auth + run-ownership
  // guard with a fresh token.
  private readonly maxSessionMs = parseNumericEnv('SSE_MAX_SESSION_MS', DEFAULT_MAX_SESSION_MS);
  // SSE-BUG-002 part 2: hard deadline on the first-writer SUBSCRIBE — see
  // subscribeWithDeadline(). Generous enough to ride out a normal ioredis reconnect
  // backoff, but orders of magnitude under the idle window so a wedged subscriber is
  // converted into the existing fail-fast instead of stranding piggybacked viewers.
  private readonly subscribeTimeoutMs = parseNumericEnv('SSE_SUBSCRIBE_TIMEOUT_MS', 10_000);

  /** channel -> set of per-connection entries. Exactly one Redis SUBSCRIBE per channel. */
  private readonly channels = new Map<string, Set<ConnEntry>>();

  /** Channels with a CONFIRMED live Redis SUBSCRIBE. cleanup() only UNSUBSCRIBEs a
   *  channel present here, so a never-subscribed (failed/hung/piggyback) channel
   *  never issues an UNSUBSCRIBE against a possibly-wedged subscriber. */
  private readonly subscribedChannels = new Set<string>();

  /**
   * RES-SSE-3/RES-SSE-4: every currently-live connection, regardless of which
   * channel/run it is watching. Populated when a connection is admitted
   * (mirrors `res.on('close', ...)` registration — added before the first
   * await that could race a disconnect) and removed by cleanup(). Backs three
   * needs that all want "every live connection, not scoped by channel":
   * `broadcastGatewayEvent` (gateway-degraded/recovered/shutdown), the
   * SIGTERM drain wait (RES-SSE-4a), and the process-wide soft connection
   * ceiling (RES-SSE-4b, `allConnections.size`).
   */
  private readonly allConnections = new Set<ConnEntry>();
  /** Live (orgId, connId) slots refreshed together on one shared interval per pod. */
  private readonly liveSlotEntries = new Map<ConnEntry, readonly [string, string]>();
  private slotTouchTimer: ReturnType<typeof setInterval> | null = null;

  /** Slots that are being given back. The shutdown waits for them, before Redis is left. */
  private readonly releases = new Set<Promise<void>>();
  private readonly waiting = new WaitingEvents();
  /** The clients whose buffer is full, also those whose stream has ended and who have not taken the rest yet. */
  private readonly behind = new Set<ConnEntry>();

  /**
   * RES-SSE-3: true while a gateway-degraded broadcast has fired and no
   * matching gateway-recovered has fired yet. ioredis's 'reconnecting' event
   * can fire repeatedly during backoff for the SAME outage — this flag is
   * what limits the broadcast to (at most) one gateway-degraded frame per
   * outage episode per connection, and gates gateway-recovered so the
   * subscriber's INITIAL connect-on-boot 'ready' (no preceding outage) never
   * broadcasts a spurious "recovered".
   */
  private subscriberDegraded = false;

  /**
   * RES-SSE-4a: true from the moment `beforeApplicationShutdown` runs — every
   * NEW `subscribe()` call is rejected (503 + Retry-After) so the client is
   * routed to a different pod immediately instead of being admitted onto a
   * stream that will be force-closed within `shutdownDrainMs` anyway.
   * Already-admitted connections are UNAFFECTED by this flag; they only see
   * the `gateway-shutdown` broadcast and the eventual force-close backstop.
   */
  private draining = false;

  /**
   * RES-SSE-4a: bounded grace window `beforeApplicationShutdown` waits for
   * already-open connections to close naturally (in response to the
   * `gateway-shutdown` broadcast) before returning control to Nest's shutdown
   * sequence, which then proceeds to the `forceCloseConnections: true`
   * backstop (appBootstrap.ts nestFactoryOptions). Override via
   * SHUTDOWN_DRAIN_MS.
   */
  private readonly shutdownDrainMs = parseNumericEnv('SHUTDOWN_DRAIN_MS', 4000);

  /** Poll granularity for the drain wait — small enough that the wait exits
   * promptly once connections close, without busy-looping. Not env-tunable:
   * an internal implementation detail, not an operational knob. */
  private readonly drainPollMs = 100;

  /**
   * RES-SSE-4b: process-wide soft ceiling on concurrent SSE connections — a
   * backstop against aggregate fd/memory exhaustion that the per-org cap
   * (OrgSlotAccountingService, Redis-backed, cluster-global) does not cover:
   * many orgs each comfortably under their own cap can still, in aggregate,
   * exhaust ONE instance. Enforced via `allConnections.size`, an in-process
   * counter — unlike the per-org cap there is no fail-open-on-Redis-error
   * question, since this check can never itself fail. Override via
   * MAX_TOTAL_CONNECTIONS.
   */
  private readonly maxTotalConnections = parseNumericEnv('MAX_TOTAL_CONNECTIONS', 2000);

  constructor(
    @Inject(SUBSCRIBER_REDIS) private readonly subscriber: Redis,
    private readonly slots: OrgSlotAccountingService,
    private readonly logger: KFLogger,
  ) {}

  onModuleInit(): void {
    // SSE-2: exactly ONE 'message' listener for the whole gateway; dispatch by channel.
    // SSE-GW-3: JSON.parse + frame build happen ONCE per published message here, not
    // once per writer, so fan-out to N viewers costs O(1) parse regardless of N.
    this.subscriber.on('message', (ch: string, message: string) => {
      const set = this.channels.get(ch);
      if (!set) return;

      // Parse once — a malformed payload is discarded here rather than per-writer.
      let parsed: { type?: unknown; runId?: unknown } | undefined;
      try {
        parsed = JSON.parse(message) as { type?: unknown; runId?: unknown };
      } catch {
        // Log the SIZE of the unparseable payload, never its content. `message` is a
        // string, so `.length` counts UTF-16 code units (NOT bytes) and under-reports
        // any multi-byte payload; Buffer.byteLength gives the true UTF-8 byte size, so
        // the `byteLength` key stays honest (2026-08-14-ssefanoutser-1-3).
        this.logger.warn('Unparseable SSE message (dispatcher)', { channel: ch, byteLength: Buffer.byteLength(message) });
        return;
      }

      // SSE-GW-9: guard undefined/non-string type; fallback to 'message'.
      const rawType = typeof parsed.type === 'string' && parsed.type ? parsed.type : 'message';
      // SSE-GW-13: CR/LF strip is the real injection guard — svc publishes via
      // JSON.stringify which produces single-line output, so the multi-line
      // re-encoding in safeData is defensive-only and effectively dead in practice.
      const safeType = rawType.replace(/[\r\n]/g, '');
      // SSE-SEC-008/SSE-BUG-014: normalise ALL three SSE line terminators (LF,
      // CRLF, and a LONE CR). EventSource treats a bare CR as a line terminator,
      // so a raw CR left in the payload could terminate the data line early and
      // inject synthetic SSE fields/events. Matches the CR/LF strip on safeType
      // above. Defense-in-depth: svc publishes via JSON.stringify (single-line,
      // no raw control chars), so this only bites a non-conforming publisher.
      const safeData = message.replace(/\r\n|\r|\n/g, '\ndata: ');
      // No `id:` line — see SSE-GW-2 comment in the writer below.
      const frame = Buffer.from(`event: ${safeType}\ndata: ${safeData}\n\n`);
      // Sentinel sourced from shared-dto (see constants.ts RUN_FINISHED_EVENT_TYPE)
      // so a terminal-event rename cannot silently disable proactive cleanup below
      // (2026-08-07-ssefanoutser-1-1).
      const isFinished = parsed.type === RUN_FINISHED_EVENT_TYPE;
      const msgRunId = typeof parsed.runId === 'string' ? parsed.runId : '';

      const pf: ParsedFrame = { msgRunId, safeType, frame, isFinished };
      for (const entry of set) {
        try {
          entry.write(ch, pf);
        } catch (err) {
          // SSE-BUG-002(3): one connection's writer must never abort fan-out to
          // the rest (nor throw out of this shared 'message' handler).
          this.logger.error('SSE writer threw during dispatch', { channel: ch, err });
        }
      }
    });

    // RES-SSE-3: surface the SUBSCRIBER client's own connection health to every
    // connected client. Before this, a Redis outage silently dropped every real
    // event while the heartbeat kept the stream looking alive (SSE-GW-2) — the
    // client had no signal to distinguish "healthy but quiet" from "degraded".
    // 'reconnecting' can fire repeatedly during ioredis's backoff for the SAME
    // outage; `subscriberDegraded` samples that down to one gateway-degraded
    // broadcast per episode. 'ready' also fires on the subscriber's INITIAL
    // connect at boot — only broadcast gateway-recovered when coming back from
    // an actually-broadcasted degraded state, never on first connect.
    this.subscriber.on('reconnecting', () => {
      if (this.subscriberDegraded) return;
      this.subscriberDegraded = true;
      this.broadcastGatewayEvent('gateway-degraded', { reason: 'redis-reconnecting' });
    });
    this.subscriber.on('ready', () => {
      if (!this.subscriberDegraded) return;
      this.subscriberDegraded = false;
      this.broadcastGatewayEvent('gateway-recovered', {});
    });
  }

  /**
   * RES-SSE-3/RES-SSE-4: pushes an out-of-band, gateway-level SSE event to
   * EVERY currently-connected client, regardless of which run/channel it is
   * watching — used for gateway-degraded/gateway-recovered (RES-SSE-3b, this
   * file's subscriber listeners above) and gateway-shutdown (RES-SSE-4a).
   *
   * Wire format: `event: <eventType>\ndata: <json>\n\n` — the SAME SSE frame
   * shape a run event uses, but with NO `runId` in the payload (these are not
   * per-run events) and delivered via `writeRaw`, which bypasses the
   * per-channel/per-runId filtering the ordinary `write` path applies. Web
   * clients should treat these as INFORMATIONAL (e.g. a "reconnecting to live
   * updates" banner) — never a substitute for the per-run event stream, which
   * keeps flowing through the same `EventSource` once the underlying issue
   * clears. Known event types as of RES-SSE-3/4:
   *   - `gateway-degraded`  — data: { reason: 'redis-reconnecting' }
   *   - `gateway-recovered` — data: {}
   *   - `gateway-shutdown`  — data: { retryAfterMs: number } (RES-SSE-4a)
   *
   * Never throws: one connection's writer failing must not abort delivery to
   * the rest (mirrors the per-channel dispatch loop in onModuleInit above,
   * SSE-BUG-002(3)).
   */
  private broadcastGatewayEvent(eventType: string, data: Record<string, unknown>): void {
    const frame = Buffer.from(`event: ${eventType}\ndata: ${JSON.stringify(data)}\n\n`);
    for (const entry of this.allConnections) {
      try {
        entry.writeRaw(frame);
      } catch (err) {
        this.logger.error('SSE writer threw during gateway broadcast', { eventType, err });
      }
    }
  }

  /**
   * RES-SSE-4a: SIGTERM drain. Wired via Nest's `beforeApplicationShutdown`
   * hook, which runs AFTER `onModuleDestroy()` handlers but BEFORE Nest closes
   * the underlying HTTP server (NestJS lifecycle-events docs) and before
   * `onApplicationShutdown()`, where Redis is left (RedisLifecycle) — i.e. before
   * `forceCloseConnections: true` (appBootstrap.ts nestFactoryOptions)
   * forcibly severs every open SSE stream with zero warning. Requires
   * `app.enableShutdownHooks()` (main.ts) to be wired at all.
   *
   * Sequence: (1) stop admitting NEW streams — `subscribe()`'s draining check
   * (below) returns 503 + Retry-After immediately, so a client mid-reconnect is
   * routed to a different pod rather than admitted onto a stream about to be
   * force-closed; (2) push one `gateway-shutdown` frame to every ALREADY-open
   * connection so its `EventSource` can proactively reconnect (browsers
   * auto-reconnect on stream end, and the connect-time `retry: 5000` hint
   * means it lands on another pod); (3) wait up to `shutdownDrainMs` for those
   * connections to close NATURALLY (polled via `allConnections.size`, exiting
   * early the moment the last one leaves rather than always waiting out the
   * full window); (4) end the streams that are left, and wait until every slot is
   * given back; (5) return, letting Nest's shutdown sequence proceed to the
   * `forceCloseConnections` backstop.
   *
   * Never throws: a shutdown path must not itself block or crash shutdown.
   */
  async beforeApplicationShutdown(signal?: string): Promise<void> {
    this.draining = true;
    if (this.slotTouchTimer) {
      clearInterval(this.slotTouchTimer);
      this.slotTouchTimer = null;
    }
    this.logger.log('SSE gateway draining for shutdown', {
      signal,
      drainMs: this.shutdownDrainMs,
      activeConnections: this.allConnections.size,
    });
    this.broadcastGatewayEvent('gateway-shutdown', { retryAfterMs: this.shutdownDrainMs });

    const deadline = Date.now() + this.shutdownDrainMs;
    while (this.allConnections.size > 0) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      await this.delay(Math.min(this.drainPollMs, remaining));
    }
    this.logger.log('SSE gateway drain window complete', { remainingConnections: this.allConnections.size });
    for (const entry of [...this.allConnections]) entry.fail();
    // Bounded by the command client's timeout.
    await Promise.all(this.releases);
  }

  /** Never rejects: a slot that is not given back ages out (OrgSlotAccountingService). */
  private releaseSlot(orgId: string, connId: string): Promise<void> {
    const release = this.slots
      .release(orgId, connId)
      .catch((err: unknown) => this.logger.error('SSE slot release failed', { orgId, err }))
      .finally(() => this.releases.delete(release));
    this.releases.add(release);
    return release;
  }

  /** Asked before each write, so one event may go beyond the limit by its own size. */
  private limitTotalBacklog(): void {
    while (this.waiting.bytes > MAX_TOTAL_BACKLOG_BYTES && this.behind.size > 0) {
      const farthest = [...this.behind].reduce((a, b) => (b.waiting() > a.waiting() ? b : a));
      farthest.cutOff();
    }
  }

  private refuseDraining(res: Response): void {
    res.statusCode = 503;
    res.setHeader('Retry-After', '1');
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify({ error: 'gateway_shutting_down' }));
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  /**
   * SSE-BUG-002 part 2: issue the first-writer SUBSCRIBE under a hard deadline.
   *
   * The SUBSCRIBER client is deliberately built with `maxRetriesPerRequest: null` and NO
   * `commandTimeout` (redisClients.provider.ts) — a long-lived SUBSCRIBE must survive
   * extended reconnects so ioredis can auto-resubscribe the channel set. The flip side is
   * that a SUBSCRIBE issued into a wedged connection can pend FOREVER, and nothing else
   * in the stack converts that hang into a rejection.
   *
   * That gap mattered because the caller's rollback fail-fasts every piggybacked writer
   * so each EventSource reconnects and re-elects a fresh first-writer (SSE-BUG-001) — and
   * a hang bypassed it entirely. The hung first-writer was still reaped by its pre-armed
   * idle timer, but its cleanup() saw a piggybacker on the channel, so the channel
   * survived in `channels` with `subscribedChannels` never populated: the piggybacker
   * kept a heartbeating, healthy-looking SSE stream on a channel Redis was never
   * subscribed to, and saw nothing of the run for up to SSE_IDLE_TIMEOUT_MS while it
   * actually completed. Rejecting at the deadline routes the hang through that same
   * fail-fast, so the symptom is bounded by seconds instead of the idle window.
   *
   * `Promise.race` attaches handlers to BOTH inputs, so a SUBSCRIBE that rejects late
   * (after the deadline already won the race) is still handled and cannot surface as an
   * unhandled rejection. A SUBSCRIBE that RESOLVES late leaves at most one orphaned Redis
   * subscription with no `channels` entry: the dispatcher drops messages on it, and the
   * next viewer's SUBSCRIBE — idempotent server-side — re-adopts the channel and
   * repopulates `subscribedChannels`. Bounded and self-healing, so a late resolve needs
   * no compensating UNSUBSCRIBE here.
   */
  private async subscribeWithDeadline(channel: string): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        this.subscriber.subscribe(channel),
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(() => reject(new SubscribeTimeoutError(this.subscribeTimeoutMs)), this.subscribeTimeoutMs);
        }),
      ]);
    } finally {
      // Always clear: on the success path this is what keeps a healthy long-lived stream
      // from being torn down (and the event loop pinned) by a stray deadline timer.
      if (timer) clearTimeout(timer);
    }
  }

  /**
   * @param expiresAtMs when the access token of the request expires: the stream ends then at the latest.
   */
  async subscribe(runId: string, orgId: string, res: Response, expiresAtMs: number): Promise<void> {
    // RES-SSE-4a: reject NEW streams once draining for shutdown — this pod is
    // going away within `shutdownDrainMs` regardless, so route the client to a
    // different pod immediately instead of admitting a stream (and consuming
    // a per-org slot) that will just be force-closed shortly after. Checked
    // BEFORE any admission work, mirroring the org-cap 429 branch below.
    if (this.draining) return this.refuseDraining(res);

    // RES-SSE-4b: process-wide soft connection ceiling, checked BEFORE the
    // per-org admit() so an instance already at capacity doesn't spend a
    // Redis round trip (or reserve a per-org slot) on a connection it's about
    // to reject anyway. Mirrors the org-cap 429 body shape below (`limit`
    // reports what THIS check actually enforced, not a second env copy of
    // it — same discipline as the org-cap's `count`).
    if (this.allConnections.size >= this.maxTotalConnections) {
      res.statusCode = 429;
      res.setHeader('Retry-After', '5');
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'too_many_connections', limit: this.maxTotalConnections }));
      return;
    }

    // SSE-PERF-001: unique per-connection id, tracked (with a heartbeat-refreshed
    // liveness score) in OrgSlotAccountingService instead of a persistent
    // INCR/DECR counter, so a crashed/SIGKILLed gateway self-heals the org's
    // slot count instead of leaking it forever.
    const connId = randomUUID();
    const { admitted, count } = await this.slots.admit(orgId, connId);
    if (!admitted) {
      res.statusCode = 429;
      res.setHeader('Content-Type', 'application/json');
      // Report the limit admit() ACTUALLY enforced (its returned `count`), not this
      // service's own SSE_PER_ORG_LIMIT read. OrgSlotAccountingService and
      // SseFanoutService each parse SSE_PER_ORG_LIMIT independently, so the two copies
      // can diverge; the 429 body must reflect the real admission decision, not the
      // local duplicate (2026-08-07-ssefanoutser-1-3).
      res.end(JSON.stringify({ error: 'too_many_streams', limit: count }));
      return;
    }

    // SSE-BUG-003: the admit() above is the FIRST await, and the close/error
    // handlers are only registered below. A client that disconnects during that
    // round-trip fires the Response's 'close' event with no listener attached —
    // and Node does not replay it — so the disconnect would otherwise be missed,
    // leaking the slot just reserved and writing headers/frames to a dead socket.
    // Re-check res.destroyed here (mirroring the `if (cleaned) return` guard used
    // for the later subscribe await): release the reserved slot and bail. From
    // here to the res.on('close') registration below everything is synchronous,
    // so no further disconnect can slip past unobserved.
    if (res.destroyed) {
      await this.releaseSlot(orgId, connId);
      return;
    }
    // The shutdown began meanwhile, and has told those that were connected.
    if (this.draining) {
      this.refuseDraining(res);
      await this.releaseSlot(orgId, connId);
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
    // SSE-PERF-002: since when res.write() has reported backpressure (its
    // internal buffer is full) and we're waiting for 'drain'. While backed up
    // we stop resetting the idle timer, so a stalled-but-chatty connection is
    // still reachable by the reaper instead of being kept alive forever by
    // events it can never actually flush to the client.
    let behindSince: number | null = null;
    // Boxed so the cleanup closure can reference the interval handle before setInterval is called.
    const hb: { timer?: ReturnType<typeof setInterval> } = {};
    // SSE-SEC-001-A: absolute-session-cap handle, boxed for the same reason as hb —
    // the cleanup closure (defined below, but callable on the fast path BEFORE the
    // cap is armed) must be able to read/clear it while it is still undefined.
    const session: { timer?: ReturnType<typeof setTimeout> } = {};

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
      if (behindSince !== null) return; // SSE-PERF-002: don't let a congested socket defer the reaper
      if (idleTimer) clearTimeout(idleTimer);
      idleTimer = setTimeout(() => {
        this.logger.warn('SSE connection idle-timed-out; reaping', { channel });
        void cleanup();
      }, this.idleTimeoutMs);
    };

    // SSE-PERF-002: `res.write()` returning false is no reason to leave a frame out: one
    // large frame does that on a healthy connection, and the client would never learn what
    // it missed (sse-gateway-004-04). Node keeps the frames. A client that falls too far
    // behind is cut off instead: it comes back, and asks for what it missed.
    const held = new Set<() => void>();
    const letGo = (): void => {
      this.behind.delete(entry);
      for (const release of held) release();
      held.clear();
    };
    // Not at the end of the stream: the client may still take the rest.
    res.on('close', letGo);
    const cutOff = (): void => {
      this.logger.warn('SSE client is too far behind; closing its stream', { channel, backlogBytes: res.writableLength });
      res.destroy();
      letGo();
      void cleanup();
    };
    const attemptWrite = (chunk: Buffer): void => {
      if (cleaned || res.writableEnded) return;
      this.limitTotalBacklog();
      if (behindSince !== null && res.writableLength > MAX_BACKLOG_BYTES && Date.now() - behindSince > MAX_BEHIND_MS) cutOff();
      if (cleaned) return;
      const release = this.waiting.hold(chunk);
      held.add(release);
      const ok = res.write(chunk, () => {
        held.delete(release);
        release();
      });
      if (!ok && behindSince === null) {
        behindSince = Date.now();
        this.behind.add(entry);
        res.once('drain', () => {
          behindSince = null;
          this.behind.delete(entry);
        });
      }
    };

    const writer: WriteFn = (ch, pf) => {
      if (ch !== channel) return; // defensive; dispatcher already keys by channel
      if (pf.msgRunId !== runId) return; // defense-in-depth: runId guard (channels already isolate)
      resetIdleTimer(); // a real run event keeps the connection alive
      // No `id:` line is emitted — Redis pub/sub is fire-and-forget; Last-Event-ID
      // reconnect resume is not supported. Missed events during reconnects must be
      // reconciled via a run-status re-fetch on stream end. The web client performs
      // this reconciliation: on stream close/error it invalidates the run-status
      // query via queryClient.invalidateQueries, so the UI self-corrects within one
      // polling cycle. Implementing true resume (Redis Streams + XADD/XREAD with id:
      // frames) is tracked as a follow-up (see SSE-GW-2).
      attemptWrite(pf.frame); // SSE-5 / SSE-PERF-002
      if (pf.isFinished) void cleanup();
    };

    // SSE-BUG-001: the per-connection registry entry — its `write` fans a frame to
    // this connection, its `fail` routes to this connection's OWN idempotent
    // cleanup() so a peer (e.g. the first-writer whose SUBSCRIBE failed) can tear
    // down every writer that piggybacked onto a channel that never subscribed.
    // RES-SSE-3/RES-SSE-4: `writeRaw` delivers an out-of-band gateway-level frame
    // (see broadcastGatewayEvent) — same backpressure-aware path as `write`, but
    // without the per-channel/runId filtering `writer` applies above.
    const entry: ConnEntry = { write: writer, writeRaw: attemptWrite, fail: () => void cleanup(), waiting: () => res.writableLength, cutOff };
    // RES-SSE-3/RES-SSE-4: track this connection for gateway-wide broadcasts, the
    // SIGTERM drain wait, and the process-wide connection ceiling. Added as soon
    // as the connection is registered (mirrors res.on('close', ...) above, which
    // is also registered before any further await) — removed by cleanup() below.
    this.allConnections.add(entry);
    this.liveSlotEntries.set(entry, [orgId, connId]);
    if (!this.slotTouchTimer) {
      this.slotTouchTimer = setInterval(() => {
        if (this.liveSlotEntries.size > 0) void this.slots.touchBatch([...this.liveSlotEntries.values()]);
      }, this.heartbeatMs);
      this.slotTouchTimer.unref?.();
    }

    const cleanup = async (): Promise<void> => {
      if (cleaned) return;
      cleaned = true;
      if (hb.timer) clearInterval(hb.timer);
      if (idleTimer) clearTimeout(idleTimer);
      if (session.timer) clearTimeout(session.timer); // SSE-SEC-001-A: clear the absolute cap
      this.allConnections.delete(entry); // RES-SSE-3/RES-SSE-4
      this.liveSlotEntries.delete(entry);
      if (this.liveSlotEntries.size === 0 && this.slotTouchTimer) {
        clearInterval(this.slotTouchTimer);
        this.slotTouchTimer = null;
      }
      const set = this.channels.get(channel);
      set?.delete(entry);
      const isLast = !!set && set.size === 0;
      // SSE-1: the channel map entry is removed once the last writer leaves.
      if (isLast) this.channels.delete(channel);
      // Never reject: cleanup is fired via `void cleanup()` (close/finish/idle/error),
      // so a Redis hiccup must not surface as an unhandled rejection that crashes the process.
      // End the socket and release the org slot FIRST. Neither depends on the Redis
      // SUBSCRIBER, so a wedged/closing subscriber must not pin the socket or leak
      // the slot (SSE-BUG-002 part 1). res.end() re-enters this handler via 'close';
      // the `cleaned` guard above makes that a no-op.
      if (!res.writableEnded && !res.destroyed) res.end();
      // A client that takes nothing any more would keep the rest in memory for good.
      if (res.writableLength > 0) setTimeout(() => res.destroy(), FLUSH_TIMEOUT_MS).unref();
      // SSE-PERF-006: the UNSUBSCRIBE and the per-org slot release are INDEPENDENT
      // resources and must not share a try — if unsubscribe rejects (subscriber
      // connection closing/reconnecting), the release must still run, or the org's
      // slot is leaked.
      await this.releaseSlot(orgId, connId);
      // UNSUBSCRIBE last, best-effort, and ONLY for a channel we actually subscribed
      // (the subscribedChannels gate keeps a never-subscribed channel — a
      // failed/hung/piggyback first-writer — from issuing an UNSUBSCRIBE against a
      // possibly-wedged subscriber, SSE-BUG-002 part 1).
      //
      // RACE (SSE-BUG-002 part 1 follow-up): `isLast` was computed synchronously at the
      // top of cleanup(), but this decision runs AFTER the `await this.slots.release(...)`
      // above — a real Redis ZREM round-trip that stretches to seconds whenever the
      // command client is slow or reconnecting, which is exactly when clients reconnect
      // en masse. The channel map entry was already deleted above, so inside that window
      // a new viewer of the same run is elected a FRESH first-writer, SUBSCRIBEs, and
      // goes fully live. Acting on the stale `isLast` snapshot would UNSUBSCRIBE that
      // live stream out from under it, leaving it registered in `channels` with no Redis
      // subscription: heartbeats but zero run events until the idle reap, and every
      // later viewer piggybacks onto the same dead set. So re-validate against CURRENT
      // state — UNSUBSCRIBE only while no writer holds the channel — rather than trusting
      // the snapshot. (`isLast` remains the map-eviction decision above, where it is
      // still fresh.) A viewer arriving after this check cannot be stranded: the map
      // entry is gone, so it is elected a first-writer and issues its own SUBSCRIBE,
      // which ioredis pipelines AFTER our already-issued UNSUBSCRIBE on the shared
      // subscriber connection — leaving the channel subscribed.
      if (!this.channels.has(channel) && this.subscribedChannels.delete(channel)) {
        try {
          await this.subscriber.unsubscribe(channel);
        } catch (err) {
          this.logger.error('SSE unsubscribe failed', { channel, err });
        }
      }
    };

    // SSE-BUG-002(1): arm the idle reaper BEFORE the subscribe await so a hung
    // first-writer SUBSCRIBE (offline queue, retryless subscriber) is still reaped
    // and its slot reclaimed, instead of being held until the client disconnects.
    // resetIdleTimer() clears any prior timer first, so re-arming after a
    // successful subscribe (below) is idempotent.
    resetIdleTimer();

    // Register writer; SUBSCRIBE only for the FIRST writer on this channel.
    let set = this.channels.get(channel);
    if (!set) {
      set = new Set<ConnEntry>();
      this.channels.set(channel, set);
      set.add(entry);
      try {
        await this.subscribeWithDeadline(channel);
      } catch (err) {
        this.logger.error('SSE subscribe failed', { channel, err, timedOut: err instanceof SubscribeTimeoutError });
        // SSE-BUG-001: end every stream on the channel, so that its client comes back and
        // the first of them issues a new SUBSCRIBE. Also when the viewer that issued this
        // one is gone (sse-gateway-004-02). The channel leaves the registry first, so that
        // nobody joins it; unless it left with its last viewer, and somebody else has
        // subscribed to it since. Each fail() runs that connection's own idempotent
        // cleanup(), which has no UNSUBSCRIBE to do.
        if (this.channels.get(channel) === set) this.channels.delete(channel);
        for (const e of [...set]) e.fail();
        return;
      }
      // SSE-BUG-002(1): subscribe SUCCEEDED. Decide on whether ANY writer is still
      // live on the channel — NOT merely on this connection's `cleaned` flag: a
      // co-viewer may have piggybacked onto this pending subscribe, in which case
      // this first-writer's cleanup() removed only its OWN entry and left the
      // channel (and the piggybacker) in place. Gating the undo on `cleaned` alone
      // would tear that live co-viewer's channel down and orphan it.
      const liveSet = this.channels.get(channel);
      if (!liveSet || liveSet.size === 0) {
        // Fully orphaned: this first-writer was reaped/closed while the subscribe
        // was pending and no one piggybacked (its cleanup() ran before
        // subscribedChannels held the channel, so it skipped the UNSUBSCRIBE).
        // Undo the now-orphaned Redis SUBSCRIBE and keep the map clean for a fresh
        // re-elect.
        this.channels.delete(channel);
        try {
          await this.subscriber.unsubscribe(channel);
        } catch (err) {
          this.logger.error('SSE late-unsubscribe of an orphaned channel failed', { channel, err });
        }
        return;
      }
      // At least one writer (this one and/or a piggybacker) is live — record the
      // confirmed subscription so cleanup() UNSUBSCRIBEs when the LAST writer leaves.
      // (If THIS connection was cleaned but a piggybacker kept the channel alive,
      // the `if (cleaned) return` guard below skips arming this dead connection's
      // heartbeat while leaving the live piggybacker's stream intact.)
      this.subscribedChannels.add(channel);
    } else {
      set.add(entry);
    }

    // sse-gateway-02-F1 / sse-gateway-01-F1: Guard heartbeat + idle-timer setup
    // against the race where the client disconnects WHILE `await subscriber.subscribe`
    // was pending (first-writer branch above). In that case cleanup() already ran
    // (close/error handlers are registered before the await), set `cleaned = true`,
    // cleared hb.timer (still undefined at that point), and ended the response.
    // Without this guard we would create a NEW setInterval after cleanup has already
    // finished, and cleanup's `if (cleaned) return;` guard would prevent it from
    // ever being cleared — orphaning the timer object and pinning the event loop.
    if (cleaned) return;

    // Heartbeat keeps the connection observable; a comment frame (`:` prefix) is
    // ignored by EventSource but proves liveness to the client and proxies. The
    // SAME tick also refreshes this connection's liveness score in
    // OrgSlotAccountingService (SSE-PERF-001) — a live connection never goes
    // stale; only a crashed/partitioned one stops refreshing and ages out.
    hb.timer = setInterval(() => {
      if (behindSince === null) attemptWrite(HEARTBEAT);
    }, this.heartbeatMs);
    resetIdleTimer();

    // SSE-SEC-001 Part A: absolute one-shot cap — NOT reset by writes/heartbeats,
    // unlike the idle timer. A continuously-active stream that never idles still
    // closes here, so web has to come back through the full auth + ownership guard.
    session.timer = setTimeout(
      () => {
        this.logger.log('SSE connection reached the session cap or the expiry of its token; closing for re-auth', { channel });
        void cleanup();
      },
      Math.min(this.maxSessionMs, expiresAtMs - Date.now()),
    );
  }
}
