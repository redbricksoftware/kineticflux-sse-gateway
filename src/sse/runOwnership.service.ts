import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import { Injectable } from '@nestjs/common';
import { KFLogger } from '@kineticflux/logger';
import { internalHmacCanonicalStringV2 } from '@kineticflux/shared-dto/network';
import { parseNumericEnv } from '../bootValidation.js';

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
 */

/**
 * Shape for entries in the in-memory ownership cache.
 *
 * RES-SSE-3: a cache-miss lookup that could not be completed AUTHORITATIVELY
 * (network error/timeout, svc non-2xx, contract-violating body) is now ALSO
 * cached — as an 'unavailable' marker with its own (wider) TTL — instead of
 * driving a fresh HMAC-signed svc call on every single connection attempt
 * during an outage. An 'org' entry is svc's definitive answer (a real org, or
 * null for a real 404); an 'unavailable' entry carries no org at all, since
 * it says nothing about the run — only that the last lookup couldn't
 * complete. See `storeUnavailable` / the cache-read branch in `getRunOrg`.
 */
type CacheEntry = { kind: 'org'; org: string | null; expiresAt: number } | { kind: 'unavailable'; expiresAt: number };

/** Per-(org,user) miss-counter entry for the SSE-GW-7 rate-limiter. */
interface MissCounter {
  /** Everything charged against this window: settled misses PLUS in-flight holds. */
  count: number;
  /** The subset of `count` still in flight — holds not yet settled or refunded. */
  provisional: number;
  windowStart: number;
}

/**
 * runownership-1-1: receipt for a provisional charge, redeemed exactly once by
 * `settleCharge`. It pins the counter OBJECT and its window so a hold taken in
 * one window can never be settled against a later one.
 */
interface MissHold {
  key: string;
  entry: MissCounter;
  windowStart: number;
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

  /** Cap to bound memory usage in long-running gateway processes.
   * Env-overridable (SVC_RUN_OWNER_CACHE_MAX_SIZE) so the hard cap is tunable
   * and testable. */
  private readonly cacheMaxSize = parseNumericEnv('SVC_RUN_OWNER_CACHE_MAX_SIZE', 10_000);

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
  // runownership-1-1 (gate/charge TOCTOU): (2) used to be implemented by charging
  // only AFTER the fetch settled, which left the gate a pure read. N parallel
  // lookups for N DISTINCT runs therefore all passed a gate none of them had
  // paid for — the single-flight map below only collapses SAME-run lookups — so
  // the budget bounded sequential probing only and a burst drove unbounded
  // HMAC-signed svc calls in one window. The gate now takes a PROVISIONAL hold
  // in the same synchronous step (no await between the check and the charge, so
  // the pair is atomic), and the hold is REFUNDED when the lookup turns out to
  // be own-org or infra — which keeps (2) and (3) intact. A hold also bounds
  // per-user CONCURRENCY at maxMissesPerWindow, which is what keeps a probe
  // flood in check during an svc outage when (3) makes every failure free.
  //
  // This counter is in-process only — multi-replica deployments do not aggregate
  // across instances, so the effective cap is N×maxMissesPerWindow per user for N
  // replicas. Unlike this limiter, the per-org SSE *connection* cap is
  // Redis-backed (OrgSlotAccountingService ZSET) and therefore cluster-global;
  // the per-instance miss limiter is an accepted advisory approximation (moving
  // it to a Redis INCR+EXPIRE would unify the two scopes).
  private readonly maxMissesPerWindow = parseNumericEnv('SVC_RUN_OWNER_MAX_MISSES', 20);
  private readonly missWindowMs = parseNumericEnv('SVC_RUN_OWNER_MISS_WINDOW_MS', 60_000);
  /** `${orgId}\n${userId}` → { count, windowStart }. Same-key resets happen in
   * place on window rollover; cross-key eviction is handled by chargeMiss's
   * sweep + hard-cap (SSE-SEC-004), mirroring storeCache below. */
  private readonly missCounters = new Map<string, MissCounter>();
  /** Cap to bound missCounters memory in long-running gateway processes.
   * Env-overridable (SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE), mirroring cacheMaxSize. */
  private readonly missCounterMaxSize = parseNumericEnv('SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE', 10_000);

  /** In-memory TTL cache: flowRunId → { org, expiresAt }. */
  private readonly cache = new Map<string, CacheEntry>();

  /**
   * SSE-PERF-005: in-flight ownership lookups, keyed by flowRunId. When several
   * org members open the stream for the same run simultaneously (a team watching
   * a run start), the first cache-miss registers its Promise here and every
   * concurrent miss awaits the SAME promise instead of firing its own
   * HMAC-signed svc call — collapsing an N-way fan-out to one request and
   * charging the per-org miss-rate limiter once per distinct fetch, not once per
   * viewer (which previously let a burst of legitimate concurrent viewers burn
   * the miss budget and get spuriously 403'd).
   */
  private readonly inflight = new Map<string, Promise<string | null>>();

  constructor(private readonly logger: KFLogger) {}

  /** Current number of cached ownership entries (memory-bounding observability). */
  get cacheEntryCount(): number {
    return this.cache.size;
  }

  /** Current number of miss-counter entries (memory-bounding observability, SSE-SEC-004). */
  get missCounterEntryCount(): number {
    return this.missCounters.size;
  }

  /**
   * SSE-GW-7: Per-(org,user) limiter key. Keying on the user — not just the org —
   * ensures one member probing non-owned run UUIDs cannot exhaust the budget for
   * their colleagues (SSE-SEC-006). userId is always present on an authenticated
   * request; org-only is a defensive fallback for the (unused) no-user path.
   */
  private missKey(orgId: string, userId?: string): string {
    return userId ? `${orgId}\n${userId}` : orgId;
  }

  /**
   * SSE-GW-7 gate (pure — does NOT mutate the counter). Returns the number of ms
   * the caller should wait if the key is already at/over the miss cap (caller
   * must short-circuit and signal 429), or `null` if a fetch is allowed.
   * Charging is done by `chargeProvisional` immediately after a passing gate.
   */
  private missGateRemainingMs(key: string): number | null {
    const entry = this.missCounters.get(key);
    if (!entry) return null;
    const elapsed = Date.now() - entry.windowStart;
    if (elapsed >= this.missWindowMs) return null; // window rolled → allowed
    if (entry.count < this.maxMissesPerWindow) return null; // under budget
    const windowRemainingMs = this.missWindowMs - elapsed;
    // runownership-1-1: when SETTLED misses alone are still under budget, the block
    // comes from in-flight holds, which release within one fetch timeout. A
    // whole-window Retry-After would be a lie that costs a legitimate viewer a
    // minute for a queue that clears in seconds. Once real misses fill the
    // budget the honest answer is the window remainder again.
    const settled = entry.count - entry.provisional;
    if (settled < this.maxMissesPerWindow) return Math.min(windowRemainingMs, this.timeoutMs);
    return windowRemainingMs;
  }

  /**
   * runownership-1-1: take a PROVISIONAL hold on the per-(org,user) budget, called in
   * the same synchronous step as the gate that just passed. Returns a receipt
   * that `settleCharge` redeems once the lookup resolves — converting the hold
   * into a spent miss, or refunding it for own-org / infra outcomes.
   *
   * Charging up-front (rather than only after the fetch, as before) is what
   * closes the burst: with no await between the gate read and this mutation,
   * N parallel lookups cannot all observe the same unpaid budget.
   *
   * SSE-SEC-004: same-key window rollover resets the entry in place, but that
   * left cross-key growth unbounded — a distinct (orgId,userId) counter, once
   * created, was never removed. Before inserting a NEW/reset counter, sweep
   * other entries whose window has fully elapsed.
   *
   * FIX-ROUND-1: at the hard cap after the sweep, evict exactly the SINGLE
   * OLDEST entry (Map iteration order == insertion order for keys never
   * re-.set() while still live — true here, since a live entry is only ever
   * mutated in place) rather than clear()ing the whole map. Unlike
   * `cache`/storeCache (a perf cache, safe to mass-evict), `missCounters` IS the
   * security control — a clear() at cap let any single actor's flood-to-cap wipe
   * every OTHER (org,user)'s in-progress throttle budget process-wide, including
   * identities already sitting at their miss cap (a rate-limiter bypass).
   * Evicting one entry per over-cap insert disturbs at most one other identity's
   * budget per attacker miss.
   */
  private chargeProvisional(key: string): MissHold {
    const now = Date.now();
    const entry = this.missCounters.get(key);
    if (entry && now - entry.windowStart < this.missWindowMs) {
      entry.count += 1;
      entry.provisional += 1;
      return { key, entry, windowStart: entry.windowStart };
    }
    // About to insert a new (or window-rolled) counter — sweep expired entries
    // first to bound cross-key growth.
    for (const [k, e] of this.missCounters) {
      if (now - e.windowStart >= this.missWindowMs) {
        this.missCounters.delete(k);
      }
    }
    // Hard cap: if still at max after the sweep, evict only the single oldest
    // entry — never a mass clear() (see FIX-ROUND-1 note above).
    if (this.missCounters.size >= this.missCounterMaxSize) {
      const oldestKey = this.missCounters.keys().next().value;
      if (oldestKey !== undefined) this.missCounters.delete(oldestKey);
    }
    const fresh: MissCounter = { count: 1, provisional: 1, windowStart: now };
    this.missCounters.set(key, fresh);
    return { key, entry: fresh, windowStart: now };
  }

  /**
   * runownership-1-1: redeem a hold taken by `chargeProvisional`. A chargeable
   * outcome leaves the count spent; anything else refunds it.
   *
   * The hold is DROPPED when its counter is no longer the live one for that key
   * — the window rolled, or the entry was evicted by the hard cap. Refunding
   * then would hand back budget the current window never spent, and settling
   * then would charge it for a lookup that started before it existed. Both the
   * object identity and the window are checked: identity alone is sufficient
   * today (rollover replaces the object wholesale), but the windowStart check
   * keeps this correct if rollover is ever changed to reset in place.
   */
  private settleCharge(hold: MissHold, chargeable: boolean): void {
    const current = this.missCounters.get(hold.key);
    if (current === undefined || current !== hold.entry || current.windowStart !== hold.windowStart) return;
    current.provisional = Math.max(0, current.provisional - 1);
    if (!chargeable) current.count = Math.max(0, current.count - 1);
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
   * Returns the run's organizationId, or `null` if the run authoritatively
   * does not exist (svc answered — a real 404). A lookup that could NOT be
   * completed authoritatively (RES-SSE-2 — network error/timeout, svc non-2xx,
   * or a contract-violating body) throws RunOwnershipUnavailableError instead
   * of also collapsing to `null`, so the controller can tell "svc is down"
   * apart from "this run genuinely doesn't exist / isn't yours".
   *
   * Results are cached: positive for `cacheTtlMs` (run→org is immutable),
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
    const token = process.env.SVC_INTERNAL_TOKEN;
    if (!baseUrl || !token) {
      this.logger.error('Run-ownership check misconfigured: SVC_INTERNAL_URL or SVC_INTERNAL_TOKEN unset', {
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

    // OWN-1: check the in-memory cache before making a network call.
    const cached = this.cache.get(flowRunId);
    if (cached !== undefined && cached.expiresAt > Date.now()) {
      if (cached.kind === 'unavailable') {
        // RES-SSE-3: replay the "retry later" signal from cache — no fresh
        // svc round trip. retryAfterMs is the REMAINING cache TTL (not the
        // fresh-failure default) so the client backs off exactly as long as
        // this entry is still live. Never charged to the miss-rate budget
        // below: this returns before the gate/charge is even reached, mirroring
        // how a fresh non-authoritative outcome is always free (isChargeableMiss).
        throw new RunOwnershipUnavailableError(Math.max(0, cached.expiresAt - Date.now()));
      }
      return cached.org;
    }

    // SSE-PERF-005: coalesce concurrent misses for the same run. If a lookup is
    // already in flight, await it instead of firing a duplicate svc call — and
    // skip the miss-rate gate/charge below, so concurrent viewers of one run
    // count as a single miss.
    const existing = this.inflight.get(flowRunId);
    if (existing) return existing;

    // SSE-GW-7 gate: block a NEW cache-miss fetch only when the caller's
    // per-(org,user) budget is ALREADY exhausted. Cache hits and coalesced
    // in-flight callers never reach here.
    //
    // runownership-1-1: the gate and the provisional charge are ONE synchronous step
    // — nothing between them awaits — so a parallel burst of distinct-run
    // lookups is bounded by the budget instead of every caller reading the same
    // unpaid counter. The hold is refunded below for own-org and infra
    // outcomes, which is what keeps legitimate first views free
    // (SSE-BUG-006/ARCH-007, runownership-1-2).
    const missKey = orgId ? this.missKey(orgId, userId) : undefined;
    let hold: MissHold | undefined;
    if (missKey !== undefined) {
      const remainingMs = this.missGateRemainingMs(missKey);
      if (remainingMs !== null) {
        this.logger.warn('Run-ownership miss-rate limit reached; suppressing fetch (SSE-GW-7)', {
          orgId,
          userId,
          windowMs: this.missWindowMs,
        });
        // Distinct from the fail-closed null: signal a retry-able 429, not a 403.
        throw new RunOwnershipRateLimitedError(remainingMs);
      }
      hold = this.chargeProvisional(missKey);
    }

    // The hold is settled on the in-flight promise, so it is redeemed exactly
    // once per distinct fetch — not once per coalesced caller (SSE-PERF-005).
    const lookup = this.fetchOwner(flowRunId, requestId, parsed, token).then(
      (result) => {
        if (hold !== undefined && orgId !== undefined) this.settleCharge(hold, this.isChargeableMiss(result, orgId));
        // RES-SSE-2: settle the charge (a non-authoritative outcome is always
        // refunded — see isChargeableMiss) BEFORE surfacing the distinguishable
        // "unavailable" signal, so the anti-probing budget accounting above is
        // unaffected by whether the caller ends up seeing a thrown error here.
        if (!result.authoritative) {
          throw new RunOwnershipUnavailableError(this.unavailableRetryAfterMs);
        }
        return result.org;
      },
      (err: unknown) => {
        // fetchOwner catches its own failures, so this arm should be
        // unreachable — but an unredeemed hold would permanently shrink this
        // key's budget for the rest of the window, so never leave one dangling.
        if (hold !== undefined) this.settleCharge(hold, false);
        throw err;
      },
    );
    this.inflight.set(flowRunId, lookup);
    try {
      return await lookup;
    } finally {
      this.inflight.delete(flowRunId);
    }
  }

  /**
   * Performs the actual HMAC-signed svc ownership fetch and caches the result.
   * Extracted so getRunOrg can coalesce concurrent callers onto one call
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
    const headers = this.buildHmacHeaders(token, 'GET', path, requestId);

    // RES-SSE-2: exactly one bounded retry, and ONLY for a network-error/timeout
    // failure of the fetch call itself (connection refused, DNS failure,
    // abort). A resolved non-2xx HTTP response (401/5xx below) is svc actually
    // answering — that is not retried here.
    let resp: Response;
    try {
      resp = await this.attemptFetch(url, headers);
    } catch (err) {
      this.logger.warn('Run-ownership check failed (fetch/timeout error); retrying once', { err });
      await this.delay(this.retryDelayMs);
      try {
        resp = await this.attemptFetch(url, headers);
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
        this.storeUnavailable(flowRunId, Date.now() + this.infraNegCacheTtlMs);
        return { org: null, authoritative: false };
      }
    }

    try {
      if (resp.status === 404) {
        this.discardBody(resp);
        // Run does not exist yet — cache with the short negative TTL. Capture `now`
        // at store time so a slow fetch doesn't shave the window.
        this.storeCache(flowRunId, null, Date.now() + this.negCacheTtlMs);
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
        this.storeUnavailable(flowRunId, Date.now() + this.infraNegCacheTtlMs);
        return { org: null, authoritative: false };
      }
      const body = (await resp.json()) as { organizationId?: unknown };
      const org = typeof body.organizationId === 'string' ? body.organizationId : null;
      // Positive hits cached for the long TTL. A 200 with a bad/missing org
      // (svc schema drift) is treated like the 404 case — short neg TTL — so it
      // isn't pinned and self-heals once svc is fixed. Capture `now` at store time.
      this.storeCache(flowRunId, org, Date.now() + (org !== null ? this.cacheTtlMs : this.negCacheTtlMs));
      // A contract-violating body is svc drift, not evidence about the caller.
      return { org, authoritative: org !== null };
    } catch (err) {
      this.logger.warn('Run-ownership check failed (response parse error)', { err });
      // An unparseable body — the lookup never completed, so it says nothing
      // about the run (runownership-1-2). NOT retried: svc DID respond, so
      // this is a body-contract problem, not a dropped packet.
      // RES-SSE-3: cache the unavailability so a same-run retry during a
      // sustained outage doesn't re-fetch.
      this.storeUnavailable(flowRunId, Date.now() + this.infraNegCacheTtlMs);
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
   * Sweeps expired entries to bound memory growth, then — if the map is still
   * at/above the hard cap after the sweep — clears it entirely (prefer a cold
   * cache over unbounded growth). Shared by `storeCache` and (RES-SSE-3)
   * `storeUnavailable` so both cache-entry kinds get identical eviction.
   */
  private evictExpiredForInsert(): void {
    const now = Date.now();
    for (const [key, entry] of this.cache) {
      if (entry.expiresAt <= now) {
        this.cache.delete(key);
      }
    }
    if (this.cache.size >= this.cacheMaxSize) {
      this.cache.clear();
    }
  }

  /** Inserts a definitive ('org') entry into the cache — see `evictExpiredForInsert`. */
  private storeCache(flowRunId: string, org: string | null, expiresAt: number): void {
    this.evictExpiredForInsert();
    this.cache.set(flowRunId, { kind: 'org', org, expiresAt });
  }

  /**
   * RES-SSE-3: inserts an 'unavailable' marker — a cache-miss lookup that
   * could NOT be completed authoritatively. Replayed by the cache-read branch
   * in `getRunOrg` as a fresh RunOwnershipUnavailableError, so repeated
   * connection attempts during an svc outage get the fast 503 without a new
   * network round trip each time. See `evictExpiredForInsert`.
   */
  private storeUnavailable(flowRunId: string, expiresAt: number): void {
    this.evictExpiredForInsert();
    this.cache.set(flowRunId, { kind: 'unavailable', expiresAt });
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
  private buildHmacHeaders(token: string, method: string, path: string, requestId?: string): Record<string, string> {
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
      // OWN-3: use caller-supplied requestId for correlation, or mint a fresh one.
      'X-Request-Id': requestId ?? randomUUID(),
    };
  }
}
