import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import { Inject, Injectable } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { KFLogger } from '@kineticflux/logger';
import { internalHmacCanonicalStringV2 } from '@kineticflux/shared-dto/network';
import { parseNumericEnv } from '../bootValidation.js';
import { COMMAND_REDIS } from '../redis/tokens.js';
import { sseOwnerCacheKey, sseOwnerMissBaseKey } from '../constants.js';

/**
 * Resolves a flow run's owning organizationId so the SSE controller can gate
 * subscriptions by run↔org ownership (security audit CRIT-G1).
 *
 * The gateway has no DB of its own (deliberately Redis-only), so rather than
 * duplicate the TypeORM entity layer it calls svc's internal ownership endpoint
 * (`GET /internal/runs/:id/owner`) over the existing SVC_INTERNAL_TOKEN channel.
 *
 * Auth matches every other svc `/internal/*` consumer: a Bearer SVC_INTERNAL_TOKEN
 * plus the v2 HMAC headers (canonical string
 * `method\npath\ntimestamp\nnonce\nsha256hex(body)`, HMAC-SHA256 keyed by the
 * token) built via shared-dto's `internalHmacCanonicalStringV2` — the single
 * source of truth svc's verifier (`svc/src/artifacts/guards/hmac-verifier.ts`)
 * and the runner signer also consume, so the canonical string cannot drift by
 * hand. See `buildHmacHeaders` below. (RE-1 cutover 2026-06-04 — svc verifies
 * v2 only.)
 *
 * Fails CLOSED: any misconfiguration, network error, non-2xx, or unparseable
 * body resolves to `null` (treated as "not owned" by the controller → 403).
 *
 * RW-POLISH-sse-3 — Redis-backed cache + miss-rate limiter (multi-replica
 * parity): both the ownership cache and the SSE-GW-7 anti-probing miss
 * counter used to be per-process in-memory Maps, so N gateway replicas meant
 * N independent caches and an effective N×maxMissesPerWindow budget per user.
 * Both now live in Redis via the shared COMMAND_REDIS client (the same
 * finite-retry, timeout-bounded connection OrgSlotAccountingService uses),
 * so every replica shares one cache and one budget. FAILS OPEN on any Redis
 * error — mirroring OrgSlotAccountingService's fail-open shape exactly: a
 * Redis blip must never make ownership checks WORSE than before this cache/
 * limiter existed (a cache-read failure degrades to "cache miss, fetch from
 * svc"; a miss-gate failure degrades to "allow, unenforced for this call").
 * The local in-flight coalescing map (`inflight`, SSE-PERF-005) stays
 * per-process by design — it is a same-tick optimization to collapse
 * concurrent callers of the SAME instance onto one svc fetch, not a
 * correctness/security control, so nothing is lost by not distributing it.
 */

/** Per-flowRunId cache payload persisted as a JSON string in Redis. */
type CachePayload = { kind: 'org'; org: string | null } | { kind: 'unavailable' };

/**
 * RW-POLISH-sse-3: receipt for a miss-rate charge, redeemed exactly once by
 * `refundMiss`. `bucketKey` is the FULL Redis key for one fixed rate-limit
 * window (`<base>:<bucket>`, see `sseOwnerMissBaseKey` / `chargeMissAndGate`)
 * — each window gets its own permanently-unique key, so a refund can never be
 * misapplied into a LATER window's counter (the hazard the old in-memory
 * design closed via JS object identity — see `chargeMissAndGate`'s doc for
 * why bucketed keys make that unnecessary here). `undefined` (not this type)
 * signals a fail-opened charge — nothing was recorded, so there is nothing to
 * refund.
 */
interface MissHold {
  bucketKey: string;
}

/**
 * Outcome of one svc ownership fetch.
 *
 * runownership-1-2: `org: null` alone cannot drive the anti-probing limiter, because
 * the service fails closed to null for two very different reasons — svc gave a
 * definitive "no such run", or the lookup never completed. `authoritative`
 * separates them.
 */
interface OwnerLookup {
  /** The run's owning org, or null (unknown run, or a failed-closed lookup). */
  org: string | null;
  /**
   * True only when svc answered definitively about the run: a 200 carrying a
   * valid organizationId, or a 404 "no such run". False for a network error,
   * timeout, any other non-2xx (5xx, 401 misconfig), or a 200 whose body does
   * not match the contract — those say something about the infrastructure, not
   * about the caller, and must not be charged to them.
   */
  authoritative: boolean;
}

/**
 * Thrown by getRunOrg when the caller's ownership-miss budget is exhausted
 * (SSE-SEC-006 / SSE-BUG-006 / SSE-ARCH-007). This is a DISTINCT signal from the
 * fail-closed `null` return (which the controller maps to 403 "not owned"): a
 * rate-limited lookup is a "retry later" condition, so the controller maps this
 * to HTTP 429 with a `Retry-After` header instead of a 403 that clients cannot
 * tell apart from a real authorization denial.
 */
export class RunOwnershipRateLimitedError extends Error {
  constructor(public readonly retryAfterMs: number) {
    super('Run-ownership miss-rate limit exceeded');
    this.name = 'RunOwnershipRateLimitedError';
  }

  /** Retry-After in whole seconds (>=1), for the HTTP header. */
  get retryAfterSeconds(): number {
    return Math.max(1, Math.ceil(this.retryAfterMs / 1000));
  }
}

/**
 * RES-SSE-2: thrown by getRunOrg when a cache-miss lookup could not be
 * completed AUTHORITATIVELY (`OwnerLookup.authoritative === false` —
 * network error/timeout, svc non-2xx, or a contract-violating 200 body).
 *
 * Before this, every failed lookup collapsed to the SAME fail-closed `null`
 * the controller maps to 403 — indistinguishable from a genuine "this run
 * belongs to a different org" denial. An svc outage therefore 403'd new
 * streams exactly like a real authorization denial, and (once the 15-minute
 * session cap forced re-auth mid-outage) silently killed an already-running
 * stream's ability to reconnect. This is a DISTINCT "retry later" signal —
 * the controller maps it to 503 + Retry-After instead, mirroring the
 * existing RunOwnershipRateLimitedError → 429 + Retry-After pattern.
 */
export class RunOwnershipUnavailableError extends Error {
  constructor(public readonly retryAfterMs: number) {
    super('Run-ownership check unavailable (svc unreachable or answered non-authoritatively)');
    this.name = 'RunOwnershipUnavailableError';
  }

  /** Retry-After in whole seconds (>=1), for the HTTP header. */
  get retryAfterSeconds(): number {
    return Math.max(1, Math.ceil(this.retryAfterMs / 1000));
  }
}

@Injectable()
export class RunOwnershipService {
  /** Per-request timeout for the internal call. Override via env for slow envs. */
  private readonly timeoutMs = parseNumericEnv('SVC_INTERNAL_TIMEOUT_MS', 5000);

  /**
   * RES-SSE-2: delay before the single bounded retry of a network-error/timeout
   * fetch failure. Override via SVC_RUN_OWNER_RETRY_DELAY_MS. Applies ONLY to
   * `fetch()` itself throwing (connection refused, DNS failure, abort/timeout)
   * — never to a resolved non-2xx HTTP response (401/5xx), which is a real
   * answer from svc, not a dropped packet.
   */
  private readonly retryDelayMs = parseNumericEnv('SVC_RUN_OWNER_RETRY_DELAY_MS', 250);

  /**
   * RES-SSE-2: Retry-After (ms) carried on RunOwnershipUnavailableError when a
   * lookup fails closed non-authoritatively. Short by design — this signals a
   * transient infra hiccup the caller's EventSource should retry soon, not a
   * rate-limit window. Override via SVC_RUN_OWNER_UNAVAILABLE_RETRY_MS.
   */
  private readonly unavailableRetryAfterMs = parseNumericEnv('SVC_RUN_OWNER_UNAVAILABLE_RETRY_MS', 5000);

  /**
   * Positive-hit TTL: run→org is immutable once assigned, so 5 minutes is safe.
   * Override via SVC_RUN_OWNER_CACHE_TTL_MS.
   */
  private readonly cacheTtlMs = parseNumericEnv('SVC_RUN_OWNER_CACHE_TTL_MS', 5 * 60 * 1000);

  /**
   * Negative-hit TTL: don't pin a not-yet-existing run forever — it may be
   * created soon after the first miss. Override via SVC_RUN_OWNER_NEG_CACHE_TTL_MS.
   * This is for a REAL, authoritative 404 only — see `infraNegCacheTtlMs` below
   * for the (deliberately wider) TTL used when svc couldn't be reached at all.
   */
  private readonly negCacheTtlMs = parseNumericEnv('SVC_RUN_OWNER_NEG_CACHE_TTL_MS', 5000);

  /**
   * RES-SSE-3: TTL for the cached 'unavailable' marker (a cache-miss lookup
   * that could not complete authoritatively — network error/timeout, svc
   * non-2xx, or a contract-violating body). Deliberately WIDER than
   * `negCacheTtlMs`: a real 404 is cheap to re-verify and self-heals fast
   * (the run may appear moments later), but during a sustained svc outage the
   * short 5s window meant every actively-retried run drove a fresh
   * HMAC-signed fetch (plus the one bounded retry) every 5 seconds — extra
   * load on exactly the dependency that's already struggling. Override via
   * SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS.
   */
  private readonly infraNegCacheTtlMs = parseNumericEnv('SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS', 15_000);

  // SSE-GW-7: Ownership-miss rate limiter. Purpose: cap how many cache-miss svc
  // calls a single authenticated user can drive by probing distinct non-owned /
  // non-existent run UUIDs within a fixed window (the 5s negative TTL means each
  // distinct UUID triggers a fresh fetch).
  //
  // Two semantics this limiter MUST get right (SSE-SEC-006/BUG-006/ARCH-007):
  //  1. Keyed per (orgId, userId), NOT per org. One member probing cannot exhaust
  //     the whole org's budget and deny colleagues (insider-DoS). userId comes
  //     from the authenticated request; org-only is a defensive fallback.
  //  2. Only CHARGEABLE misses count against the budget — an AUTHORITATIVE
  //     lookup (svc answered) that did not resolve to the caller's own org:
  //     unknown run (404), or a run owned by a DIFFERENT org (a probe). A
  //     positive lookup that resolves to the caller's OWN org is legitimate
  //     first-viewer traffic (every newly created run is a cache miss for its
  //     first viewer) and MUST NOT consume the budget — otherwise an org
  //     legitimately starting >maxMissesPerWindow runs/min gets spurious 429s.
  //  3. runownership-1-2: an INFRASTRUCTURE failure is not evidence about the caller
  //     and is likewise free. Network errors, timeouts, svc 5xx, a 401 from a
  //     token/clock misconfig and a contract-violating 200 body all fail closed
  //     to the same `null`, but charging them turns an svc outage into 429s for
  //     legitimate viewers lasting up to a window past recovery. See
  //     `OwnerLookup.authoritative`.
  //
  // RW-POLISH-sse-3 (Redis, multi-replica parity): the counter is now a FIXED
  // time-window counter keyed `<base>:<bucket>` (bucket = floor(now /
  // missWindowMs)) in Redis, incremented via atomic INCR. Redis's own
  // single-threaded command execution serializes concurrent INCRs across the
  // ENTIRE fleet — closing the exact TOCTOU the old design's synchronous JS
  // "provisional hold in the same tick as the gate check" existed to solve
  // (runownership-1-1), and doing it CORRECTLY across replicas instead of only
  // within one process. A charge later found to be non-chargeable (own-org
  // resolution, or an infra failure — see `isChargeableMiss`) is refunded via
  // DECR on the SAME bucket key; because each fixed window gets a permanently
  // distinct key, a refund can NEVER be misapplied into a later window's live
  // counter (the "rollover accounting" hazard the old design closed via JS
  // object identity — see `refundMiss`).
  //
  // Simplification versus the old in-memory design: the old `missGateRemainingMs`
  // returned a SHORT Retry-After (~one fetch timeout) when a denial was caused
  // purely by in-flight (not-yet-settled) holds, versus the full window when
  // caused by genuinely spent budget — distinguishing "provisional" from
  // "settled" misses. A fixed Redis counter does not track that distinction
  // (doing so would need a Lua script or a second counter for one UX nicety);
  // every denial here returns the time remaining until the CURRENT bucket
  // closes. This is a deliberate, accepted simplification — a valid, if
  // sometimes conservative, Retry-After — not a correctness gap.
  private readonly maxMissesPerWindow = parseNumericEnv('SVC_RUN_OWNER_MAX_MISSES', 20);
  private readonly missWindowMs = parseNumericEnv('SVC_RUN_OWNER_MISS_WINDOW_MS', 60_000);

  /**
   * SSE-PERF-005: in-flight ownership lookups, keyed by flowRunId. When several
   * org members open the stream for the same run simultaneously (a team watching
   * a run start), the first cache-miss registers its Promise here and every
   * concurrent miss awaits the SAME promise instead of firing its own
   * HMAC-signed svc call — collapsing an N-way fan-out to one request and
   * charging the per-org miss-rate limiter once per distinct fetch, not once per
   * viewer (which previously let a burst of legitimate concurrent viewers burn
   * the miss budget and get spuriously 403'd). Deliberately kept per-process
   * (NOT moved to Redis, RW-POLISH-sse-3): it is a same-tick fan-in optimization
   * for concurrent callers of THIS instance, not a correctness or security
   * control — nothing is lost by not distributing it, and distributing it would
   * need cross-process promise sharing, which Redis cannot express directly.
   */
  private readonly inflight = new Map<string, Promise<string | null>>();

  constructor(
    private readonly logger: KFLogger,
    @Inject(COMMAND_REDIS) private readonly command: Redis,
  ) {}

  /**
   * SSE-GW-7: Per-(org,user) limiter base key. Keying on the user — not just the
   * org — ensures one member probing non-owned run UUIDs cannot exhaust the
   * budget for their colleagues (SSE-SEC-006). userId is always present on an
   * authenticated request; org-only is a defensive fallback for the (unused)
   * no-user path.
   */
  private missKey(orgId: string, userId?: string): string {
    return sseOwnerMissBaseKey(orgId, userId);
  }

  /**
   * RW-POLISH-sse-3: atomically gate-and-charge one miss-rate slot for `baseKey`
   * against the CURRENT fixed window (bucket = floor(now / missWindowMs)).
   * INCR is atomic in Redis, so this correctly bounds a concurrent burst across
   * every replica with no separate lock — see the class-header doc.
   *
   * Fails OPEN on any Redis error: the limiter is unenforced for this call
   * (`hold: undefined`, nothing to refund later), mirroring
   * OrgSlotAccountingService's fail-open shape. A Redis blip must never turn
   * into a spurious 429 for a legitimate viewer.
   */
  private async chargeMissAndGate(baseKey: string): Promise<{ ok: true; hold: MissHold | undefined } | { ok: false; retryAfterMs: number }> {
    const now = Date.now();
    const bucket = Math.floor(now / this.missWindowMs);
    const bucketKey = `${baseKey}:${bucket}`;
    const remainingMs = (bucket + 1) * this.missWindowMs - now;
    try {
      const count = await this.command.incr(bucketKey);
      if (count === 1) {
        // First charge of this window's bucket — arm its TTL so a quiet
        // (org,user) self-cleans instead of leaving a permanent Redis key.
        await this.command.pexpire(bucketKey, this.missWindowMs);
      }
      if (count > this.maxMissesPerWindow) {
        // Denied — this call never actually consumes a slot; refund the
        // increment immediately. Routed through refundMiss so the same
        // "don't resurrect an expired key" guard applies uniformly.
        await this.refundMiss({ bucketKey });
        return { ok: false, retryAfterMs: remainingMs };
      }
      return { ok: true, hold: { bucketKey } };
    } catch (err) {
      this.logger.warn('Redis miss-rate gate/charge failed; fail-open (SSE-GW-7 unenforced for this call)', { key: bucketKey, err });
      return { ok: true, hold: undefined };
    }
  }

  /**
   * RW-POLISH-sse-3: redeem a hold taken by `chargeMissAndGate`. A `chargeable`
   * outcome (see `isChargeableMiss`) leaves the count spent; anything else
   * refunds it via DECR on the SAME bucket key the charge used.
   *
   * Guarded by PTTL > 0: if the bucket key has already expired (the fetch that
   * owned this hold took longer than the window), DECRing a non-existent Redis
   * key would CREATE a new one at -1 with NO TTL — a permanent stray key. When
   * the key is gone, its window already rolled over on its own; there is
   * nothing to refund. Because each window's bucket key is permanently unique
   * (never reused by a later window), this guard cannot skip a refund that
   * still legitimately belongs to a live window, and a refund here can never
   * be misapplied into a DIFFERENT (later) window's counter — unlike a shared
   * per-identity key, which would need the old design's JS-object-identity
   * fencing to avoid exactly that.
   *
   * `hold: undefined` (a fail-opened charge — see `chargeMissAndGate`) is a
   * no-op: nothing was ever recorded, so there is nothing to refund.
   */
  private async refundMiss(hold: MissHold | undefined): Promise<void> {
    if (!hold) return;
    try {
      const ttl = await this.command.pttl(hold.bucketKey);
      if (ttl > 0) {
        await this.command.decr(hold.bucketKey);
      }
    } catch (err) {
      this.logger.warn('Redis miss-counter refund failed (fail-open — window will self-correct)', { key: hold.bucketKey, err });
    }
  }

  /**
   * SSE-BUG-006/ARCH-007: a lookup is a CHARGEABLE miss (counts against the
   * anti-probing budget) only when svc answered AUTHORITATIVELY and the answer
   * was not the caller's own org. A positive own-org resolution is legitimate
   * first-viewer traffic; a non-authoritative result (runownership-1-2) says svc or
   * the network failed, which is not the caller's doing. Both are free.
   */
  private isChargeableMiss(result: OwnerLookup, callerOrgId: string): boolean {
    if (!result.authoritative) return false;
    return result.org !== callerOrgId;
  }

  /**
   * RW-POLISH-sse-3: read the Redis-backed ownership cache. Redis TTL enforces
   * expiry natively (no JS-side `expiresAt` bookkeeping needed) — a `GET` past
   * expiry simply returns `null`, which this treats identically to a fresh
   * miss. Fails OPEN on any Redis error or malformed payload: treated as a
   * cache miss (proceed to fetch from svc), matching "never worse than before
   * this cache existed."
   */
  private async readCache(flowRunId: string): Promise<{ kind: 'org'; org: string | null } | { kind: 'unavailable'; remainingMs: number } | undefined> {
    const key = sseOwnerCacheKey(flowRunId);
    try {
      const raw = await this.command.get(key);
      if (raw === null) return undefined;
      const parsed = JSON.parse(raw) as CachePayload;
      if (parsed.kind === 'unavailable') {
        const ttl = await this.command.pttl(key);
        // RES-SSE-3: retryAfterMs reflects the REMAINING cache TTL so a
        // well-behaved client backs off exactly as long as this entry is
        // still live, not the fresh-failure default. A non-positive PTTL
        // (the entry expired between GET and PTTL) falls back to the default.
        return { kind: 'unavailable', remainingMs: ttl > 0 ? ttl : this.infraNegCacheTtlMs };
      }
      if (parsed.kind === 'org') return { kind: 'org', org: parsed.org };
      return undefined;
    } catch (err) {
      this.logger.warn('Redis ownership-cache read failed; fail-open (treating as cache miss)', { flowRunId, err });
      return undefined;
    }
  }

  /**
   * RW-POLISH-sse-3: writes one cache entry with a Redis-native `PX` expiry.
   * Best-effort — a write failure is logged and swallowed (fail-open): the
   * CALLER's own lookup already has its answer; only a FUTURE lookup would
   * have benefited from this entry, and it will simply miss and re-fetch.
   */
  private async writeCache(flowRunId: string, payload: CachePayload, ttlMs: number): Promise<void> {
    try {
      await this.command.set(sseOwnerCacheKey(flowRunId), JSON.stringify(payload), 'PX', ttlMs);
    } catch (err) {
      this.logger.warn('Redis ownership-cache write failed; entry will not be cached (fail-open)', { flowRunId, err });
    }
  }

  private storeCache(flowRunId: string, org: string | null, ttlMs: number): Promise<void> {
    return this.writeCache(flowRunId, { kind: 'org', org }, ttlMs);
  }

  /**
   * RES-SSE-3: inserts an 'unavailable' marker — a cache-miss lookup that
   * could NOT be completed authoritatively. Replayed by the cache-read branch
   * in `getRunOrg` as a fresh RunOwnershipUnavailableError, so repeated
   * connection attempts during an svc outage get the fast 503 without a new
   * network round trip each time.
   */
  private storeUnavailable(flowRunId: string, ttlMs: number): Promise<void> {
    return this.writeCache(flowRunId, { kind: 'unavailable' }, ttlMs);
  }

  /**
   * Returns the run's organizationId, or `null` if the run authoritatively
   * does not exist (svc answered — a real 404). A lookup that could NOT be
   * completed authoritatively (RES-SSE-2 — network error/timeout, svc non-2xx,
   * or a contract-violating body) throws RunOwnershipUnavailableError instead
   * of also collapsing to `null`, so the controller can tell "svc is down"
   * apart from "this run genuinely doesn't exist / isn't yours".
   *
   * Results are cached IN REDIS (RW-POLISH-sse-3 — shared across every
   * gateway replica): positive for `cacheTtlMs` (run→org is immutable),
   * negative for `negCacheTtlMs` so a not-yet-existing run isn't pinned.
   * RES-SSE-3: a non-authoritative outcome is ALSO cached, as a distinct
   * 'unavailable' marker with its own (wider) `infraNegCacheTtlMs` — so a
   * cache HIT can now ALSO throw RunOwnershipUnavailableError, replaying the
   * "retry later" signal without a fresh svc round trip. Its `retryAfterMs`
   * reflects the REMAINING cache TTL (not the fresh-failure default), so a
   * well-behaved client backs off exactly as long as the cache entry is
   * actually still live.
   *
   * @param flowRunId  UUID of the flow run.
   * @param requestId  Optional correlation id threaded from the HTTP request.
   *                   When omitted a fresh UUID is minted. NOT cache-keyed.
   * @param orgId      Optional caller's org (used by the SSE-GW-7 miss-rate limiter).
   *                   When supplied, cache-miss fetches are gated against the
   *                   per-(org,user) miss cap; cache hits and coalesced in-flight
   *                   callers bypass the limiter.
   * @param userId     Optional caller's user id — pairs with orgId to key the
   *                   miss-rate limiter per user (SSE-SEC-006) so one member's
   *                   probing cannot exhaust a colleague's budget.
   * @throws RunOwnershipRateLimitedError when the caller's miss budget is
   *                   exhausted — a distinct "retry later" signal (controller →
   *                   429) versus the fail-closed `null` return (controller → 403).
   * @throws RunOwnershipUnavailableError (RES-SSE-2) when a cache-miss lookup
   *                   could not be completed AUTHORITATIVELY — network error/
   *                   timeout (after the one bounded retry), svc non-2xx, or a
   *                   contract-violating 200 body — OR (RES-SSE-3) when a
   *                   PRIOR such failure is still live in the cache. Distinct
   *                   from the fail-closed `null` return (controller → 403,
   *                   reserved for a lookup svc DID answer definitively:
   *                   unknown run or cross-org mismatch) — this maps to
   *                   controller → 503 + Retry-After.
   */
  async getRunOrg(flowRunId: string, requestId?: string, orgId?: string, userId?: string): Promise<string | null> {
    const baseUrl = process.env.SVC_INTERNAL_URL;
    const token = process.env.SSE_GATEWAY_INTERNAL_TOKEN || process.env.SVC_INTERNAL_TOKEN;
    if (!baseUrl || !token) {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL or SSE_GATEWAY_INTERNAL_TOKEN / SVC_INTERNAL_TOKEN unset', {
        hasUrl: Boolean(baseUrl),
        hasToken: Boolean(token),
      });
      return null;
    }

    // OWN-2 (fail-closed): SVC_INTERNAL_URL must be a valid, path-less origin.
    // `new URL(baseUrl)` throws a TypeError on a malformed value (e.g. no scheme);
    // catch it so a misconfig resolves to null (controller → 403), not an uncaught
    // rejection (controller → 500). A path component is also rejected because
    // `new URL(path, base)` would silently discard it when path is absolute.
    let parsed: URL;
    try {
      parsed = new URL(baseUrl);
    } catch {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL is not a valid URL', { baseUrl });
      return null;
    }
    if (parsed.pathname !== '/') {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL must not contain a path component', {
        baseUrl,
      });
      return null;
    }

    // SSE-PERF-005: coalesce concurrent lookups for the same run. If one is
    // already in flight, await it instead of starting a duplicate.
    //
    // RW-POLISH-sse-3 ORDERING NOTE: the entire resolution below — cache read,
    // miss-rate gate/charge, AND the svc fetch — is wrapped in ONE promise
    // (`resolveOwnership`) and registered into `inflight` SYNCHRONOUSLY here,
    // before anything is awaited. This matters now that the cache read is
    // itself an async Redis call: checking `inflight` only AFTER awaiting the
    // cache read (safe in the pre-Redis design, where the cache read was a
    // synchronous Map lookup) would leave a race window wide enough for a
    // concurrent burst to all miss the `inflight` entry and each fire an
    // independent gate/charge + fetch. Registering synchronously closes it:
    // calling `resolveOwnership(...)` starts its execution up to its own
    // first internal await and returns a pending Promise immediately, so
    // `inflight.set()` below runs in the SAME synchronous tick — a second
    // concurrent `getRunOrg()` call for the same run is guaranteed to see it.
    const existing = this.inflight.get(flowRunId);
    if (existing) return existing;

    const lookup = this.resolveOwnership(flowRunId, requestId, parsed, token, orgId, userId);
    this.inflight.set(flowRunId, lookup);
    try {
      return await lookup;
    } finally {
      this.inflight.delete(flowRunId);
    }
  }

  /**
   * RW-POLISH-sse-3: the actual cache-read → miss-gate → fetch resolution,
   * extracted so `getRunOrg` can register the WHOLE thing into `inflight`
   * synchronously (see the ordering note there) rather than only the fetch.
   */
  private async resolveOwnership(flowRunId: string, requestId: string | undefined, parsed: URL, token: string, orgId: string | undefined, userId: string | undefined): Promise<string | null> {
    // OWN-1 (RW-POLISH-sse-3: now Redis-backed): check the shared cache before
    // making a network call.
    const cached = await this.readCache(flowRunId);
    if (cached !== undefined) {
      if (cached.kind === 'unavailable') {
        // RES-SSE-3: replay the "retry later" signal from cache — no fresh
        // svc round trip. Never charged to the miss-rate budget below: this
        // returns before the gate/charge is even reached, mirroring how a
        // fresh non-authoritative outcome is always free (isChargeableMiss).
        throw new RunOwnershipUnavailableError(cached.remainingMs);
      }
      return cached.org;
    }

    // SSE-GW-7 gate: block a NEW cache-miss fetch only when the caller's
    // per-(org,user) budget is ALREADY exhausted. Cache hits (above) and
    // coalesced in-flight callers (they never reach this method at all — see
    // getRunOrg) never reach here.
    //
    // RW-POLISH-sse-3: the gate and the charge are now ONE atomic Redis INCR
    // (see chargeMissAndGate) — Redis's single-threaded execution bounds a
    // parallel burst of distinct-run lookups across every replica, not just
    // this process. The hold is refunded below for own-org and infra
    // outcomes, which is what keeps legitimate first views free
    // (SSE-BUG-006/ARCH-007, runownership-1-2).
    let hold: MissHold | undefined;
    if (orgId !== undefined) {
      const gate = await this.chargeMissAndGate(this.missKey(orgId, userId));
      if (!gate.ok) {
        this.logger.warn('Run-ownership miss-rate limit reached; suppressing fetch (SSE-GW-7)', {
          orgId,
          userId,
          windowMs: this.missWindowMs,
        });
        // Distinct from the fail-closed null: signal a retry-able 429, not a 403.
        throw new RunOwnershipRateLimitedError(gate.retryAfterMs);
      }
      hold = gate.hold;
    }

    // The hold is settled here, inside the SAME resolveOwnership() call that
    // took it — reached exactly once per distinct fetch (coalesced callers
    // await the shared promise without re-entering this method), not once per
    // coalesced caller (SSE-PERF-005).
    let result: OwnerLookup;
    try {
      result = await this.fetchOwner(flowRunId, requestId, parsed, token);
    } catch (err) {
      // fetchOwner catches its own failures, so this arm should be
      // unreachable — but an unredeemed hold would permanently shrink this
      // key's budget for the rest of the window, so never leave one dangling.
      await this.refundMiss(hold);
      throw err;
    }
    if (orgId !== undefined && !this.isChargeableMiss(result, orgId)) {
      await this.refundMiss(hold);
    }
    // RES-SSE-2: settle the charge (a non-authoritative outcome is always
    // refunded — see isChargeableMiss) BEFORE surfacing the distinguishable
    // "unavailable" signal, so the anti-probing budget accounting above is
    // unaffected by whether the caller ends up seeing a thrown error here.
    if (!result.authoritative) {
      throw new RunOwnershipUnavailableError(this.unavailableRetryAfterMs);
    }
    return result.org;
  }

  /**
   * Performs the actual HMAC-signed svc ownership fetch and caches the result.
   * Extracted so resolveOwnership can be the single shared coalescing unit
   * (SSE-PERF-005). `parsed` is the already-validated, path-less origin and
   * `token` the (already-non-empty) internal token.
   */
  private async fetchOwner(flowRunId: string, requestId: string | undefined, parsed: URL, token: string): Promise<OwnerLookup> {
    // HMAC boundary note (SSE-GW-10): flowRunId is UUID-constrained by ParseUUIDPipe
    // (controller), so encodeURIComponent produces an identical byte sequence to the raw
    // UUID — no percent-encoding occurs. svc reconstructs the signed path from request.url's
    // pathname (which URL-decodes on parse), so both sides are byte-identical for UUIDs.
    // IF non-UUID ids are ever introduced, this derivation and svc's pathname extraction
    // MUST be unified in a shared helper (internalHmacCanonicalString covers format,
    // not path derivation). See SSE-GW-10.
    const path = `/internal/runs/${encodeURIComponent(flowRunId)}/owner`;
    // Build off the already-parsed (known-valid) origin so it cannot throw uncaught.
    const url = new URL(path, parsed).toString();
    // Signed for each attempt: svc may have got the first one, and answers a nonce that it
    // has seen with 409 (sse-gateway-003-01).
    // OWN-3: the caller's requestId for correlation, or a fresh one.
    const correlationId = requestId ?? randomUUID();
    const attempt = (): Promise<Response> => this.attemptFetch(url, this.buildHmacHeaders(token, 'GET', path, correlationId));

    // RES-SSE-2: exactly one bounded retry, and ONLY for a network-error/timeout
    // failure of the fetch call itself (connection refused, DNS failure,
    // abort). A resolved non-2xx HTTP response (401/5xx below) is svc actually
    // answering — that is not retried here.
    let resp: Response;
    try {
      resp = await attempt();
    } catch (err) {
      this.logger.warn('Run-ownership check failed (fetch/timeout error); retrying once', { err });
      await this.delay(this.retryDelayMs);
      try {
        resp = await attempt();
      } catch (retryErr) {
        // Keep the logged surface minimal: never attach the token or full URL
        // to the error. NOTE: `err` is an Error instance, which KFLogger's
        // key-based redactor does NOT scrub (it only redacts credential-shaped
        // keys on plain objects) — so nothing credential-bearing may be
        // attached to a logged error here.
        this.logger.warn('Run-ownership check failed after retry (fetch/timeout error)', { err: retryErr });
        // Network error, timeout/abort survived the retry — the lookup never
        // completed, so it says nothing about the run (runownership-1-2).
        // RES-SSE-3: cache the unavailability itself so a same-run retry
        // during a sustained outage doesn't re-fetch.
        await this.storeUnavailable(flowRunId, this.infraNegCacheTtlMs);
        return { org: null, authoritative: false };
      }
    }

    try {
      if (resp.status === 404) {
        this.discardBody(resp);
        // Run does not exist yet — cache with the short negative TTL.
        await this.storeCache(flowRunId, null, this.negCacheTtlMs);
        // AUTHORITATIVE: svc looked and there is no such run. This is the probe
        // signal the miss limiter exists to count.
        return { org: null, authoritative: true };
      }
      if (!resp.ok) {
        this.discardBody(resp);
        // OWN-4/SEC-2: distinguish 401 (HMAC / token mismatch) from other failures.
        if (resp.status === 401) {
          this.logger.warn('Run-ownership check unauthorized (token mismatch or clock skew >30s/+5s)', { status: resp.status });
        } else {
          this.logger.warn('Run-ownership check returned non-2xx', { status: resp.status });
        }
        // runownership-1-2: an svc 5xx or a 401 misconfig is a gateway/svc problem.
        // The caller still gets a fail-closed 403, but it must not be billed to
        // their anti-probing budget. A prober cannot induce these: the only
        // input they control is the (UUID-validated) run id, for which svc
        // answers 404 or 200.
        // RES-SSE-3: cache the unavailability so a same-run retry during a
        // sustained outage doesn't re-fetch.
        await this.storeUnavailable(flowRunId, this.infraNegCacheTtlMs);
        return { org: null, authoritative: false };
      }
      const body = (await resp.json()) as { organizationId?: unknown };
      const org = typeof body.organizationId === 'string' ? body.organizationId : null;
      // Positive hits cached for the long TTL. A 200 with a bad/missing org
      // (svc schema drift) is treated like the 404 case — short neg TTL — so it
      // isn't pinned and self-heals once svc is fixed.
      await this.storeCache(flowRunId, org, org !== null ? this.cacheTtlMs : this.negCacheTtlMs);
      // A contract-violating body is svc drift, not evidence about the caller.
      return { org, authoritative: org !== null };
    } catch (err) {
      this.logger.warn('Run-ownership check failed (response parse error)', { err });
      // An unparseable body — the lookup never completed, so it says nothing
      // about the run (runownership-1-2). NOT retried: svc DID respond, so
      // this is a body-contract problem, not a dropped packet.
      // RES-SSE-3: cache the unavailability so a same-run retry during a
      // sustained outage doesn't re-fetch.
      await this.storeUnavailable(flowRunId, this.infraNegCacheTtlMs);
      return { org: null, authoritative: false };
    }
  }

  /** Single fetch attempt bounded by `timeoutMs`. Throws on network error, DNS
   * failure, or abort/timeout — never on a resolved non-2xx response. */
  private async attemptFetch(url: string, headers: Record<string, string>): Promise<Response> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      return await fetch(url, { method: 'GET', headers, signal: controller.signal });
    } finally {
      clearTimeout(timer);
    }
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  /**
   * runownership-1-3: release the socket on the branches that never read the body.
   * Node's global fetch is undici, where an unconsumed Response body keeps its
   * connection out of the pool until GC — worst on exactly the 404/non-2xx probe
   * paths this service exists to serve. `cancel()` can reject (a stream that
   * already errored) and throws synchronously on a locked one; neither must turn
   * a completed lookup into a failure, so both are swallowed. Not awaited — the
   * caller's answer does not depend on the socket being back yet.
   */
  private discardBody(resp: Response): void {
    try {
      void resp.body?.cancel().catch(() => undefined);
    } catch {
      // Locked/disturbed stream — nothing left to release.
    }
  }

  /**
   * v2 internal HMAC headers — canonical string
   * `method\npath\ntimestamp\nnonce\nsha256hex(body)`, built via the shared
   * `internalHmacCanonicalStringV2` (SEC-3 single source of truth, the same
   * helper svc's verifier and the runner signer use). Cannot drift from svc.
   *
   * The ownership probe is always a bodyless GET, so the body hash is
   * sha256(''); a fresh nonce is minted per request. (RE-1 cutover 2026-06-04 —
   * svc verifies v2 only.)
   */
  private buildHmacHeaders(token: string, method: string, path: string, requestId: string): Record<string, string> {
    const ts = String(Math.floor(Date.now() / 1000));
    const nonce = randomBytes(16).toString('hex');
    const bodyHash = createHash('sha256').update('').digest('hex');
    const sig = createHmac('sha256', token)
      .update(internalHmacCanonicalStringV2(method, path, ts, nonce, bodyHash))
      .digest('hex');
    return {
      Authorization: `Bearer ${token}`,
      'X-Internal-Timestamp': ts,
      'X-Internal-Nonce': nonce,
      'X-Internal-Sig-Version': '2',
      'X-Internal-Signature': sig,
      'X-Request-Id': requestId,
    };
  }
}
