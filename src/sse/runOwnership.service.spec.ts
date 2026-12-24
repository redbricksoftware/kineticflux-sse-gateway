import { createHash, createHmac } from 'node:crypto';
import type { Redis } from 'ioredis';
import type { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { internalHmacCanonicalStringV2 } from '@kineticflux/shared-dto/network';
import { RunOwnershipRateLimitedError, RunOwnershipUnavailableError, RunOwnershipService } from './runOwnership.service.js';

/**
 * RW-POLISH-sse-3: fakes just enough of ioredis's COMMAND_REDIS surface —
 * get/set(...,'PX',ms)/incr/decr/pttl/pexpire — to exercise the Redis-backed
 * ownership cache + miss-rate limiter without a live Redis. TTL bookkeeping is
 * driven by `Date.now()` (matching real Redis expiry semantics closely enough
 * for these tests), so the SAME `jest.useFakeTimers()` + `advanceTimersByTime`
 * pattern the pre-Redis in-memory-Map tests used still works unchanged.
 * Mirrors the in-repo precedent for a stateful fake Redis surface:
 * orgSlotAccounting.service.spec.ts's `makeCommandRedis` (ZSET semantics).
 */
interface MockCommandRedis {
  get: jest.Mock<Promise<string | null>, [string]>;
  set: jest.Mock<Promise<'OK'>, [string, string, 'PX', number]>;
  incr: jest.Mock<Promise<number>, [string]>;
  decr: jest.Mock<Promise<number>, [string]>;
  pttl: jest.Mock<Promise<number>, [string]>;
  pexpire: jest.Mock<Promise<0 | 1>, [string, number]>;
  /** Test-only: force the NEXT call to the named method to reject once. */
  _failNext: (method: 'get' | 'set' | 'incr' | 'decr' | 'pttl' | 'pexpire', err?: Error) => void;
  /** Test-only: raw view of the backing store for assertions. */
  _dump: () => Record<string, string>;
}

function makeCommandRedis(): MockCommandRedis {
  const store = new Map<string, { value: string; expiresAt: number | null }>();
  const pendingFailures = new Map<string, Error>();

  const consumeFailure = (method: string): Error | undefined => {
    const err = pendingFailures.get(method);
    if (err) pendingFailures.delete(method);
    return err;
  };

  /** Live (non-expired) entry, or undefined — lazily reaps an expired key on read, like real Redis. */
  const live = (key: string): { value: string; expiresAt: number | null } | undefined => {
    const e = store.get(key);
    if (!e) return undefined;
    if (e.expiresAt !== null && e.expiresAt <= Date.now()) {
      store.delete(key);
      return undefined;
    }
    return e;
  };

  const obj: MockCommandRedis = {
    get: jest.fn((key: string) => {
      const err = consumeFailure('get');
      if (err) return Promise.reject(err);
      return Promise.resolve(live(key)?.value ?? null);
    }),
    set: jest.fn((key: string, value: string, _mode: 'PX', ms: number) => {
      const err = consumeFailure('set');
      if (err) return Promise.reject(err);
      store.set(key, { value, expiresAt: Date.now() + ms });
      return Promise.resolve('OK' as const);
    }),
    incr: jest.fn((key: string) => {
      const err = consumeFailure('incr');
      if (err) return Promise.reject(err);
      // Real Redis: INCR on an absent/expired key creates it fresh, with NO TTL.
      const cur = live(key);
      const next = (cur ? Number(cur.value) : 0) + 1;
      store.set(key, { value: String(next), expiresAt: cur?.expiresAt ?? null });
      return Promise.resolve(next);
    }),
    decr: jest.fn((key: string) => {
      const err = consumeFailure('decr');
      if (err) return Promise.reject(err);
      // Real Redis: DECR on an absent/expired key creates it fresh at -1, with
      // NO TTL — the exact "resurrection" hazard refundMiss's PTTL>0 guard
      // exists to avoid triggering in the real service.
      const cur = live(key);
      const next = (cur ? Number(cur.value) : 0) - 1;
      store.set(key, { value: String(next), expiresAt: cur?.expiresAt ?? null });
      return Promise.resolve(next);
    }),
    pttl: jest.fn((key: string) => {
      const err = consumeFailure('pttl');
      if (err) return Promise.reject(err);
      const e = live(key);
      if (!e) return Promise.resolve(-2); // absent
      if (e.expiresAt === null) return Promise.resolve(-1); // no TTL
      return Promise.resolve(Math.max(0, e.expiresAt - Date.now()));
    }),
    pexpire: jest.fn((key: string, ms: number) => {
      const err = consumeFailure('pexpire');
      if (err) return Promise.reject(err);
      const e = live(key);
      if (!e) return Promise.resolve(0 as const);
      e.expiresAt = Date.now() + ms;
      return Promise.resolve(1 as const);
    }),
    _failNext: (method, err = new Error(`mock redis ${method} failure`)) => {
      pendingFailures.set(method, err);
    },
    _dump: () => {
      const out: Record<string, string> = {};
      for (const [k, v] of store) out[k] = v.value;
      return out;
    },
  };
  return obj;
}

/**
 * RW-POLISH-sse-3: `chargeMissAndGate`/`readCache` now await real (mocked)
 * Redis round trips instead of the old design's synchronous, no-await
 * JS-object gate — so a burst of concurrent `getRunOrg()` calls no longer
 * reaches `fetchMock` on the SAME microtask tick they were fired on. This
 * flushes the microtask queue (NOT the timer queue, so it is safe under
 * `jest.useFakeTimers()`) far enough that every pending mock-Redis promise in
 * the awaited chain has settled, while the still-deferred `fetchMock` calls
 * (armed via `deferFetches`) remain unresolved.
 */
async function flushMicrotasks(times = 10): Promise<void> {
  for (let i = 0; i < times; i++) {
    await Promise.resolve();
  }
}

/** Recorded calls at a given level (KFLoggerMock records instead of jest.fn stubs). */
function callsAt(logger: KFLoggerMock, level: string) {
  return logger.calls.filter((c) => c.level === level);
}

/** Minimal Response shape the service reads off a fetch result. */
interface MockResponse {
  ok: boolean;
  status: number;
  json: () => Promise<unknown>;
  /** Present only in the runownership-1-3 body-discard tests; real fetch always sets it. */
  body?: { cancel: () => Promise<void> } | null;
}
type FetchMock = jest.Mock<Promise<MockResponse>, [url: string, init: { method: string; headers: Record<string, string>; signal: AbortSignal }]>;

const ORG = '11111111-1111-1111-1111-111111111111';
const OTHER_ORG = '22222222-2222-2222-2222-222222222222';
const RUN = '33333333-3333-3333-3333-333333333333';
const RUN2 = '44444444-4444-4444-4444-444444444444';
const TOKEN = 'super-internal-token';
const BASE = 'https://svc.internal:3000';

/** Deterministic distinct run UUIDs for the miss-rate tests. */
const runUuid = (i: number): string => `${i.toString().padStart(8, '0')}-0000-0000-0000-000000000000`;

const ok200 = (org: string): MockResponse => ({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: org }) });
const notFound = (): MockResponse => ({ ok: false, status: 404, json: () => Promise.resolve({}) });

/**
 * Arms `fetchMock` so every call hangs until released, and returns the queue of
 * resolvers. Needed by the runownership-1-1 concurrency tests: the TOCTOU only exists
 * while lookups are IN FLIGHT, so the fetches must not settle on their own.
 */
function deferFetches(mock: FetchMock): Array<(r: MockResponse) => void> {
  const resolvers: Array<(r: MockResponse) => void> = [];
  mock.mockImplementation(
    () =>
      new Promise<MockResponse>((resolve) => {
        resolvers.push(resolve);
      }),
  );
  return resolvers;
}

/** Swallow a rejection so an over-budget promise never trips Node's unhandled-rejection path. */
const settleOutcome = (p: Promise<string | null>): Promise<'resolved' | 'limited' | 'error'> =>
  p.then(
    () => 'resolved' as const,
    (e: unknown) => (e instanceof RunOwnershipRateLimitedError ? ('limited' as const) : ('error' as const)),
  );

describe('RunOwnershipService', () => {
  let logger: KFLoggerMock;
  let service: RunOwnershipService;
  let fetchMock: FetchMock;
  let redis: MockCommandRedis;

  beforeEach(() => {
    logger = new KFLoggerMock();
    process.env.SVC_INTERNAL_URL = BASE;
    process.env.SVC_INTERNAL_TOKEN = TOKEN;
    fetchMock = jest.fn() as FetchMock;
    globalThis.fetch = fetchMock as unknown as typeof fetch;
    redis = makeCommandRedis();
    service = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
  });

  afterEach(() => {
    delete process.env.SVC_INTERNAL_URL;
    delete process.env.SVC_INTERNAL_TOKEN;
    (globalThis as { fetch?: typeof fetch }).fetch = undefined;
    jest.restoreAllMocks();
    jest.useRealTimers();
  });

  it('returns the organizationId from a 200 response', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).resolves.toBe(ORG);
  });

  it('calls the /internal/runs/:id/owner path on SVC_INTERNAL_URL', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe(`${BASE}/internal/runs/${RUN}/owner`);
    expect(init.method).toBe('GET');
  });

  it('sends a Bearer SVC_INTERNAL_TOKEN and a valid v2 HMAC signature', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const init = fetchMock.mock.calls[0][1];
    const headers = init.headers;

    expect(headers.Authorization).toBe(`Bearer ${TOKEN}`);
    expect(headers['X-Internal-Sig-Version']).toBe('2');
    const ts = headers['X-Internal-Timestamp'];
    const nonce = headers['X-Internal-Nonce'];
    expect(typeof nonce).toBe('string');
    expect(nonce.length).toBe(32); // 16 bytes hex
    const path = `/internal/runs/${RUN}/owner`;
    // v2 canonical: method\npath\nts\nnonce\nsha256hex(body); body is '' for the GET probe
    const bodyHash = createHash('sha256').update('').digest('hex');
    const expected = createHmac('sha256', TOKEN).update(`GET\n${path}\n${ts}\n${nonce}\n${bodyHash}`).digest('hex');
    expect(headers['X-Internal-Signature']).toBe(expected);
    // timestamp is a recent unix-seconds value
    expect(Math.abs(Number(ts) - Math.floor(Date.now() / 1000))).toBeLessThan(5);
  });

  it('prefers SSE_GATEWAY_INTERNAL_TOKEN over SVC_INTERNAL_TOKEN when set (High #5)', async () => {
    const dedicated = 'dedicated-sse-gateway-token-123456';
    process.env.SSE_GATEWAY_INTERNAL_TOKEN = dedicated;
    try {
      fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
      await service.getRunOrg(RUN);
      const init = fetchMock.mock.calls[0][1];
      expect(init.headers.Authorization).toBe(`Bearer ${dedicated}`);

      // Also works when legacy SVC_INTERNAL_TOKEN is unset completely
      delete process.env.SVC_INTERNAL_TOKEN;
      fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
      await expect(service.getRunOrg('00000000-0000-0000-0000-000000000099')).resolves.toBe(ORG);
      expect(fetchMock.mock.calls[1][1].headers.Authorization).toBe(`Bearer ${dedicated}`);
    } finally {
      delete process.env.SSE_GATEWAY_INTERNAL_TOKEN;
      process.env.SVC_INTERNAL_TOKEN = TOKEN;
    }
  });

  it('returns null on 404 (run not found)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  // RES-SSE-2: a non-2xx is svc actually answering (just not authoritatively
  // about the run) — this throws RunOwnershipUnavailableError instead of
  // failing closed to null, so the controller can map it to 503 (not 403).
  // No retry: attemptFetch resolved fine, so exactly one fetch call.
  it('RES-SSE-2: throws RunOwnershipUnavailableError on a non-2xx response (no retry — svc DID answer)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  // RES-SSE-2: a network/fetch error gets exactly ONE bounded retry before
  // failing closed — both attempts reject here, so two fetch calls total.
  it('RES-SSE-2: throws RunOwnershipUnavailableError on a network/fetch error after the one bounded retry', async () => {
    process.env.SVC_RUN_OWNER_RETRY_DELAY_MS = '1';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockRejectedValue(new Error('ECONNREFUSED'));

    await expect(s.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(callsAt(logger, 'warn').length).toBeGreaterThanOrEqual(2);

    delete process.env.SVC_RUN_OWNER_RETRY_DELAY_MS;
  });

  // RES-SSE-2: svc DID respond with a 200 — a malformed body is a body-contract
  // problem, not a dropped packet, so this is NOT retried (one fetch call).
  it('RES-SSE-2: throws RunOwnershipUnavailableError when the body has no string organizationId (no retry)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: 123 }) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('RES-SSE-2: a network error that succeeds on the ONE bounded retry resolves normally (no throw)', async () => {
    process.env.SVC_RUN_OWNER_RETRY_DELAY_MS = '1';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockRejectedValueOnce(new Error('ECONNRESET')).mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });

    await expect(s.getRunOrg(RUN)).resolves.toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    // svc may have got the first one, and refuses a nonce it has seen (sse-gateway-003-01).
    const [first, second] = fetchMock.mock.calls.map(([, init]) => init.headers);
    expect(second['X-Internal-Nonce']).not.toBe(first['X-Internal-Nonce']);
    expect(second['X-Internal-Signature']).not.toBe(first['X-Internal-Signature']);
    expect(second['X-Request-Id']).toBe(first['X-Request-Id']);

    delete process.env.SVC_RUN_OWNER_RETRY_DELAY_MS;
  });

  it('RES-SSE-2: RunOwnershipUnavailableError.retryAfterSeconds rounds ms up to whole seconds (min 1)', () => {
    expect(new RunOwnershipUnavailableError(5_000).retryAfterSeconds).toBe(5);
    expect(new RunOwnershipUnavailableError(1).retryAfterSeconds).toBe(1);
    expect(new RunOwnershipUnavailableError(2_500).retryAfterSeconds).toBe(3);
  });

  // RES-SSE-3: a non-authoritative outcome IS now cached — as a distinct
  // "unavailable" marker with its OWN (wider) TTL, separate from the real-404
  // negative cache. Before this, every single connection attempt during an
  // svc outage drove a fresh HMAC-signed fetch (plus RES-SSE-2's one bounded
  // retry), doubling load on exactly the struggling dependency. See the
  // "widened infra-unavailable cache" describe block below for the TTL/expiry
  // behavior; this test just pins that a SECOND lookup within the window is
  // served from cache (no fetch) and still throws the same signal.
  it('RES-SSE-3: a non-authoritative outcome IS cached — a second lookup within the infra-neg TTL window replays the 503 signal without a fresh fetch', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 503, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);

    // Served from the cached "unavailable" marker — svc is NOT called again,
    // and the mocked 200 below is never consumed.
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('fails closed (null) and does NOT fetch when SVC_INTERNAL_URL/TOKEN are unset', async () => {
    delete process.env.SVC_INTERNAL_URL;
    delete process.env.SVC_INTERNAL_TOKEN;
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(callsAt(logger, 'error').length).toBeGreaterThan(0);
  });

  it('aborts the request after the configured timeout, retries once, and throws RunOwnershipUnavailableError when the retry also times out', async () => {
    process.env.SVC_INTERNAL_TIMEOUT_MS = '10';
    process.env.SVC_RUN_OWNER_RETRY_DELAY_MS = '1';
    const slowService = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    // Resolve only when the signal fires abort, mimicking fetch honoring
    // AbortController. Not "Once" — RES-SSE-2's retry means BOTH attempts
    // must honor the same behavior for this test to exercise the full path.
    fetchMock.mockImplementation(
      (_url, init) =>
        new Promise<MockResponse>((_resolve, reject) => {
          init.signal.addEventListener('abort', () => reject(new Error('aborted')));
        }),
    );
    await expect(slowService.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    delete process.env.SVC_INTERNAL_TIMEOUT_MS;
    delete process.env.SVC_RUN_OWNER_RETRY_DELAY_MS;
  });

  // ── OWN-1: in-memory TTL cache ────────────────────────────────────────────

  it('OWN-1: second call for the same run resolves from cache (fetch called exactly once)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });

    const first = await service.getRunOrg(RUN);
    const second = await service.getRunOrg(RUN);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(first).toBe(ORG);
    expect(second).toBe(ORG);
  });

  it('OWN-1: null (404) is served from cache within the neg window, then refetched after it expires', async () => {
    // Use fake timers so we can advance past the negative TTL without real waiting.
    jest.useFakeTimers();

    // First call → 404 (negative cache entry stored with short TTL).
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
    const first = await service.getRunOrg(RUN2);
    expect(first).toBeNull();
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Intermediate call WITHIN the neg window → must be served from cache (no refetch).
    // Without this assertion the test would pass even if negative caching never happened.
    const within = await service.getRunOrg(RUN2);
    expect(within).toBeNull();
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Advance time past the negative TTL (default 5000 ms).
    jest.advanceTimersByTime(6000);

    // Next call after expiry → should hit svc again, this time returning ORG.
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const second = await service.getRunOrg(RUN2);
    expect(second).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it('OWN-1: positive result is served from cache within the TTL, then refetched after it expires', async () => {
    jest.useFakeTimers();

    // First call → 200 (positive cache entry stored with the long TTL, default 5min).
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const first = await service.getRunOrg(RUN2);
    expect(first).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Within the TTL → served from cache (no refetch).
    const within = await service.getRunOrg(RUN2);
    expect(within).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Advance past the positive TTL (5 min + 1s).
    jest.advanceTimersByTime(5 * 60 * 1000 + 1000);

    // Next call after expiry → refetch.
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const after = await service.getRunOrg(RUN2);
    expect(after).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  // ── RES-SSE-3: widened infra-unavailable negative cache ──────────────────
  describe('RES-SSE-3: widened infra-unavailable negative cache', () => {
    afterEach(() => {
      delete process.env.SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS;
    });

    it('serves the cached "unavailable" marker (no fetch) within the infra TTL, then refetches after it expires', async () => {
      jest.useFakeTimers();

      fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
      await expect(service.getRunOrg(RUN2)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
      expect(fetchMock).toHaveBeenCalledTimes(1);

      // Within the window (default 15s) → served from cache, no refetch.
      jest.advanceTimersByTime(10_000);
      await expect(service.getRunOrg(RUN2)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
      expect(fetchMock).toHaveBeenCalledTimes(1);

      // Past the window → fresh fetch.
      jest.advanceTimersByTime(6_000);
      fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
      await expect(service.getRunOrg(RUN2)).resolves.toBe(ORG);
      expect(fetchMock).toHaveBeenCalledTimes(2);
    });

    it('uses a WIDER default TTL than the real-404 negative cache (15s vs 5s) — the two must not share a window', async () => {
      jest.useFakeTimers();

      // Real 404 (authoritative) — the SHORT negCacheTtlMs (5s default).
      fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
      await expect(service.getRunOrg(RUN)).resolves.toBeNull();

      // Infra failure (non-authoritative) for a DIFFERENT run — the WIDE infraNegCacheTtlMs.
      fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
      await expect(service.getRunOrg(RUN2)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
      expect(fetchMock).toHaveBeenCalledTimes(2);

      // Past the SHORT 404 TTL but still within the WIDE infra TTL: the real-404
      // run refetches (its cache expired) while the infra-failure run is still
      // served from cache.
      jest.advanceTimersByTime(6_000);
      fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
      await expect(service.getRunOrg(RUN)).resolves.toBeNull(); // refetched
      await expect(service.getRunOrg(RUN2)).rejects.toBeInstanceOf(RunOwnershipUnavailableError); // still cached
      expect(fetchMock).toHaveBeenCalledTimes(3); // only the RUN refetch added a call
    });

    it('SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS overrides the default window', async () => {
      jest.useFakeTimers();
      process.env.SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS = '1000';
      const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

      fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
      await expect(s.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);

      jest.advanceTimersByTime(1500); // past the overridden 1s window
      fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
      await expect(s.getRunOrg(RUN)).resolves.toBe(ORG);
      expect(fetchMock).toHaveBeenCalledTimes(2);
    });

    it('a cache-served "unavailable" replay does NOT consume the per-(org,user) miss-rate budget', async () => {
      process.env.SVC_RUN_OWNER_MAX_MISSES = '1';
      const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
      const orgId = ORG;
      const userId = 'user-infra';

      // First lookup: infra failure — free (isChargeableMiss requires authoritative:true).
      fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
      await expect(s.getRunOrg(RUN, undefined, orgId, userId)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);

      // Second lookup for the SAME run: served from the unavailable cache marker —
      // never reaches the miss-rate gate at all. A DIFFERENT run's chargeable
      // miss must still be allowed (budget of 1 untouched by the cache replay).
      await expect(s.getRunOrg(RUN, undefined, orgId, userId)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
      expect(fetchMock).toHaveBeenCalledTimes(1);

      fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
      await expect(s.getRunOrg(RUN2, undefined, orgId, userId)).resolves.toBeNull();
      delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    });

    it('RunOwnershipUnavailableError.retryAfterMs from a cache hit reflects the REMAINING TTL, not the fresh-failure default', async () => {
      jest.useFakeTimers();
      process.env.SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS = '15000';
      const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

      fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
      await expect(s.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);

      jest.advanceTimersByTime(10_000); // 10s of the 15s window elapsed
      const err = await s.getRunOrg(RUN).catch((e: unknown) => e as RunOwnershipUnavailableError);
      expect(err).toBeInstanceOf(RunOwnershipUnavailableError);
      // ~5s left on the cached entry, not the (unrelated) fresh-failure default.
      expect((err as RunOwnershipUnavailableError).retryAfterSeconds).toBeLessThanOrEqual(5);
      expect((err as RunOwnershipUnavailableError).retryAfterSeconds).toBeGreaterThan(0);
      delete process.env.SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS;
    });
  });

  // ── OWN-2: SVC_INTERNAL_URL origin validation ─────────────────────────────

  it('OWN-2: returns null + logs error + does NOT fetch when SVC_INTERNAL_URL has a path component', async () => {
    process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000/api';
    const pathService = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

    await expect(pathService.getRunOrg(RUN)).resolves.toBeNull();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(callsAt(logger, 'error')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('path component') as string, meta: expect.objectContaining({ baseUrl: 'https://svc.internal:3000/api' }) as unknown }));
  });

  it('OWN-2: fails closed (null, no fetch, no throw) when SVC_INTERNAL_URL is not a parseable URL', async () => {
    process.env.SVC_INTERNAL_URL = 'not a url';
    const badService = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

    // Must resolve to null (fail-closed) — not reject — so the controller returns 403, not 500.
    await expect(badService.getRunOrg(RUN)).resolves.toBeNull();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(callsAt(logger, 'error')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('not a valid URL') as string, meta: expect.objectContaining({ baseUrl: 'not a url' }) as unknown }));
  });

  // ── OWN-3: correlation id forwarding ─────────────────────────────────────

  it('OWN-3: uses the supplied requestId in X-Request-Id header', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const correlationId = 'test-correlation-id-abc123';
    await service.getRunOrg(RUN, correlationId);
    const init = fetchMock.mock.calls[0][1];
    expect(init.headers['X-Request-Id']).toBe(correlationId);
  });

  it('OWN-3: mints a UUID for X-Request-Id when requestId is omitted', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const init = fetchMock.mock.calls[0][1];
    const reqId = init.headers['X-Request-Id'];
    // UUID v4 format: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
    expect(reqId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });

  // ── OWN-4 / SEC-2: 401 observability ─────────────────────────────────────

  it('OWN-4/SEC-2: logs a specific warn message on 401 (clock skew / token mismatch)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 401, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('clock skew') as string, meta: expect.objectContaining({ status: 401 }) as unknown }));
    // Must NOT log the generic non-2xx message for 401
    expect(callsAt(logger, 'warn')).not.toContainEqual(expect.objectContaining({ message: 'Run-ownership check returned non-2xx' }));
  });

  it('OWN-4: logs generic non-2xx warn for non-401 errors (e.g. 500)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: 'Run-ownership check returned non-2xx', meta: expect.objectContaining({ status: 500 }) as unknown }));
  });

  // ── SSE-GW-7 / SSE-SEC-006 / SSE-BUG-006 / SSE-ARCH-007: miss-rate limiter ──
  it('SSE-GW-7: throws RunOwnershipRateLimitedError after maxMisses NEGATIVE lookups, suppressing further fetches', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '5';
    process.env.SVC_RUN_OWNER_MISS_WINDOW_MS = '60000';
    const limitedService = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

    // Each distinct UUID misses the cache and 404s → a chargeable miss.
    fetchMock.mockResolvedValue({ ok: false, status: 404, json: () => Promise.resolve({}) });

    const orgId = ORG;
    const userId = 'prober-1';

    // First 5 distinct negatives resolve to null AND charge the budget.
    for (let i = 0; i < 5; i++) {
      await expect(limitedService.getRunOrg(runUuid(i), undefined, orgId, userId)).resolves.toBeNull();
    }
    expect(fetchMock).toHaveBeenCalledTimes(5);

    // The 6th distinct negative is over budget → rate-limited: THROWS (429 signal)
    // and does NOT fetch svc again.
    await expect(limitedService.getRunOrg(runUuid(5), undefined, orgId, userId)).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);
    expect(fetchMock).toHaveBeenCalledTimes(5);
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('miss-rate limit reached') as string, meta: expect.objectContaining({ orgId, userId }) as unknown }));

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    delete process.env.SVC_RUN_OWNER_MISS_WINDOW_MS;
  });

  it('SSE-BUG-006/ARCH-007: legitimate positive (own-org) lookups NEVER consume the budget — >maxMisses distinct runs all resolve', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '3'; // tiny budget on purpose
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    // Every distinct run resolves POSITIVELY to the caller's own org.
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });

    const userId = 'busy-org-viewer';
    // Open 10 distinct own-org runs (>maxMisses) within one window: none is a
    // chargeable miss, so none is rate-limited and each fetches exactly once.
    for (let i = 0; i < 10; i++) {
      await expect(s.getRunOrg(runUuid(i), undefined, ORG, userId)).resolves.toBe(ORG);
    }
    expect(fetchMock).toHaveBeenCalledTimes(10);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('SSE-SEC-006: per-(org,user) keying — one member exhausting their budget does NOT block a colleague in the same org', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: false, status: 404, json: () => Promise.resolve({}) }); // all negatives (chargeable)

    // The prober burns their 2-miss budget, then is rate-limited on the 3rd.
    await expect(s.getRunOrg(runUuid(0), undefined, ORG, 'prober')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(1), undefined, ORG, 'prober')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(2), undefined, ORG, 'prober')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    // A colleague in the SAME org has an independent budget — not affected by the
    // prober. (Pre-fix: a single org-wide counter would 403 the colleague too.)
    await expect(s.getRunOrg(runUuid(3), undefined, ORG, 'colleague')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(4), undefined, ORG, 'colleague')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(5), undefined, ORG, 'colleague')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('SSE-SEC-006: probing runs owned by OTHER orgs is a chargeable miss (counts against the budget)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    // Runs exist but belong to a DIFFERENT org than the caller (cross-org probe).
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: OTHER_ORG }) });

    const userId = 'cross-org-prober';
    // Service returns the run's real (other) org; the controller would 403 on the
    // mismatch. From the limiter's view each is a chargeable miss.
    await expect(s.getRunOrg(runUuid(0), undefined, ORG, userId)).resolves.toBe(OTHER_ORG);
    await expect(s.getRunOrg(runUuid(1), undefined, ORG, userId)).resolves.toBe(OTHER_ORG);
    await expect(s.getRunOrg(runUuid(2), undefined, ORG, userId)).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('SSE-SEC-006: the miss budget resets after the window rolls; the error carries a Retry-After', async () => {
    jest.useFakeTimers();
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1';
    process.env.SVC_RUN_OWNER_MISS_WINDOW_MS = '60000';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: false, status: 404, json: () => Promise.resolve({}) });

    const userId = 'u';
    // First negative charges the single-slot budget.
    await expect(s.getRunOrg(runUuid(0), undefined, ORG, userId)).resolves.toBeNull();
    // Second distinct negative in the same window → rate-limited with a bounded
    // Retry-After (<= window seconds).
    await s.getRunOrg(runUuid(1), undefined, ORG, userId).then(
      () => {
        throw new Error('expected RunOwnershipRateLimitedError');
      },
      (err: unknown) => {
        expect(err).toBeInstanceOf(RunOwnershipRateLimitedError);
        const rl = err as RunOwnershipRateLimitedError;
        expect(rl.retryAfterSeconds).toBeGreaterThan(0);
        expect(rl.retryAfterSeconds).toBeLessThanOrEqual(60);
      },
    );

    // Advance past the window → the budget resets and a new miss is allowed again.
    jest.advanceTimersByTime(61_000);
    await expect(s.getRunOrg(runUuid(2), undefined, ORG, userId)).resolves.toBeNull();

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    delete process.env.SVC_RUN_OWNER_MISS_WINDOW_MS;
  });

  it('SSE-GW-7: positive cache hits bypass the limiter entirely (no fetch, no charge)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1'; // only 1 miss allowed
    const strictService = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });

    // First call: cache miss → fetch (positive → not charged).
    const first = await strictService.getRunOrg(RUN, undefined, ORG, 'u');
    expect(first).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Second call for same UUID: cache HIT → limiter not checked, no fetch.
    const second = await strictService.getRunOrg(RUN, undefined, ORG, 'u');
    expect(second).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1); // still 1

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  // ── SSE-PERF-005: single-flight coalescing of concurrent cache misses ────────
  it('SSE-PERF-005: coalesces concurrent cache-miss lookups for the same run into a single fetch', async () => {
    let resolveFetch!: (r: MockResponse) => void;
    fetchMock.mockImplementationOnce(
      () =>
        new Promise<MockResponse>((resolve) => {
          resolveFetch = resolve;
        }),
    );

    // Three concurrent viewers open the stream for the same still-uncached run.
    const p1 = service.getRunOrg(RUN, undefined, ORG);
    const p2 = service.getRunOrg(RUN, undefined, ORG);
    const p3 = service.getRunOrg(RUN, undefined, ORG);
    await flushMicrotasks();

    resolveFetch({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);

    expect(fetchMock).toHaveBeenCalledTimes(1); // ONE svc call, not three
    expect([r1, r2, r3]).toEqual([ORG, ORG, ORG]);
  });

  it('SSE-PERF-005: concurrent same-run viewers charge the miss-rate limiter once, not once per caller', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1'; // only ONE miss allowed per window
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    let resolveFetch!: (r: MockResponse) => void;
    fetchMock.mockImplementationOnce(
      () =>
        new Promise<MockResponse>((resolve) => {
          resolveFetch = resolve;
        }),
    );

    // Three concurrent viewers of the SAME run, resolving to a chargeable miss
    // (404). Without coalescing the 2nd/3rd would each charge the limiter and,
    // with a 1-slot budget, get rate-limited; with coalescing the single fetch is
    // charged once and all three receive the same null result (no throw).
    const ps = [s.getRunOrg(RUN, undefined, ORG, 'u'), s.getRunOrg(RUN, undefined, ORG, 'u'), s.getRunOrg(RUN, undefined, ORG, 'u')];
    await flushMicrotasks();
    resolveFetch({ ok: false, status: 404, json: () => Promise.resolve({}) });
    const results = await Promise.all(ps);

    expect(results).toEqual([null, null, null]);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('SSE-PERF-005: after the in-flight lookup settles, a later miss fetches again (map is cleared)', async () => {
    jest.useFakeTimers();
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
    await service.getRunOrg(RUN2, undefined, ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Past the negative TTL → cache miss again; the in-flight entry from the first
    // call must have been removed, so this issues a fresh fetch (not a stuck promise).
    jest.advanceTimersByTime(6000);
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN2, undefined, ORG)).resolves.toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  // ── RW-POLISH-sse-3: Redis migration — cache/limiter storage, fail-open, multi-replica parity ──
  //
  // The old SSE-TEST-003 (`storeCache` sweep-then-hard-cap-clear) and SSE-SEC-004
  // (`missCounters` sweep-then-evict-oldest) tests exercised JS-Map memory-bounding
  // logic (`cacheEntryCount`/`missCounterEntryCount`, `SVC_RUN_OWNER_CACHE_MAX_SIZE`,
  // `SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE`) that no longer exists: both stores are now
  // Redis-backed, and Redis governs key lifetime/memory natively via TTL — there is no
  // JS-side Map left to sweep or cap. The tests below cover what replaced them: Redis
  // TTL self-cleanup (no JS bookkeeping needed), fail-open on a Redis error for every
  // path (cache read, cache write, miss-rate gate/charge, refund), and the actual
  // point of this migration — two service instances sharing one Redis client see one
  // consistent cache/budget, proving the multi-replica fix.

  it('RW-POLISH-sse-3: the ownership cache entry expires from Redis on its own — no JS-side sweep needed', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
    // No orgId — this is purely about the cache key, not the (separate) miss-rate key.
    await service.getRunOrg(RUN);
    expect(redis._dump()).toEqual({ [`sse:ownerCache:${RUN}`]: expect.any(String) as string });

    jest.useFakeTimers();
    jest.advanceTimersByTime(6000); // past the 5s negative TTL
    // Redis's own TTL reaps the key on the next read (the fake models this via
    // `live()`'s lazy-expiry check) — no explicit sweep/cap logic involved.
    expect(await redis.get(`sse:ownerCache:${RUN}`)).toBeNull();
  });

  it('RW-POLISH-sse-3: a Redis cache-READ failure fails open to a cache miss (fetches from svc, does not throw)', async () => {
    redis._failNext('get');
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).resolves.toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('ownership-cache read failed') as string }));
  });

  it('RW-POLISH-sse-3: a Redis cache-WRITE failure fails open (the lookup still resolves; nothing is cached)', async () => {
    redis._failNext('set');
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).resolves.toBe(ORG);
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('ownership-cache write failed') as string }));

    // The failed write means nothing was cached — a second call re-fetches.
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).resolves.toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it('RW-POLISH-sse-3: a Redis miss-gate (INCR) failure fails open — the fetch proceeds unenforced, not rate-limited', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '0'; // would deny EVERY chargeable miss if the gate were enforced
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    redis._failNext('incr');
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });

    await expect(s.getRunOrg(RUN, undefined, ORG, 'u')).resolves.toBeNull();
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('miss-rate gate/charge failed') as string }));

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it("RW-POLISH-sse-3: a Redis refund (DECR) failure fails open — logs a warning, never rejects the caller's own-org lookup", async () => {
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) }); // own-org → refundable
    redis._failNext('decr');

    await expect(s.getRunOrg(RUN, undefined, ORG, 'u')).resolves.toBe(ORG);
    expect(callsAt(logger, 'warn')).toContainEqual(expect.objectContaining({ message: expect.stringContaining('miss-counter refund failed') as string }));
  });

  it('RW-POLISH-sse-3: two RunOwnershipService instances sharing one Redis client see the SAME cache — the multi-replica fix', async () => {
    // Models two gateway replicas: separate service instances (separate
    // in-flight/coalescing maps — deliberately per-process), same Redis
    // (the actual fix). Pre-migration, replica B's in-memory Map would have
    // been cold and re-fetched from svc.
    const replicaA = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    const replicaB = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(replicaA.getRunOrg(RUN)).resolves.toBe(ORG);

    // Replica B never calls svc — it reads replica A's cache entry straight
    // out of the SHARED Redis.
    await expect(replicaB.getRunOrg(RUN)).resolves.toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it('RW-POLISH-sse-3: two RunOwnershipService instances sharing one Redis client share ONE miss-rate budget — not N×budget', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const replicaA = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    const replicaB = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: false, status: 404, json: () => Promise.resolve({}) });

    // Replica A spends 1 of the shared 2-miss budget...
    await expect(replicaA.getRunOrg(runUuid(0), undefined, ORG, 'u')).resolves.toBeNull();
    // ...replica B spends the second...
    await expect(replicaB.getRunOrg(runUuid(1), undefined, ORG, 'u')).resolves.toBeNull();
    // ...and a THIRD distinct miss on EITHER replica is rate-limited, because
    // the budget is shared, not N×2 across the two "replicas".
    await expect(replicaA.getRunOrg(runUuid(2), undefined, ORG, 'u')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);
    await expect(replicaB.getRunOrg(runUuid(3), undefined, ORG, 'u')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  // ── runownership-1-1: gate/charge TOCTOU — provisional hold + refund ────────────
  //
  // The gate used to be a PURE read taken before the fetch, with the charge
  // landing only in the .then() after it settled. N parallel lookups for N
  // DISTINCT runs therefore all passed a gate none of them had paid for (the
  // single-flight map only collapses SAME-run lookups), so the 20-misses/window
  // budget bounded sequential probing only. The gate now takes a provisional
  // hold in the same synchronous step, refunded when the lookup turns out to be
  // legitimate own-org traffic (SSE-BUG-006 semantics preserved).

  it('runownership-1-1: a CONCURRENT burst of DISTINCT-run lookups is bounded by the miss budget', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '3';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    const release = deferFetches(fetchMock);

    // 10 distinct run UUIDs fired in ONE tick: nothing is coalesced (distinct
    // runs) and nothing has settled, so pre-fix all 10 reached svc.
    const outcomes = Array.from({ length: 10 }, (_, i) => settleOutcome(s.getRunOrg(runUuid(i), undefined, ORG, 'burst-prober')));

    // RW-POLISH-sse-3: the gate/charge now awaits a (mocked) Redis INCR instead
    // of the old design's synchronous, no-await JS object mutation, so this can
    // no longer be asserted on the SAME tick the calls were fired — flush the
    // microtask queue (not the timer queue) far enough for every pending
    // lookup's gate/charge to settle, while the still-deferred fetches
    // (armed via deferFetches) remain unresolved. Atomicity is now provided by
    // Redis's own single-threaded command execution instead of JS's — see the
    // class-header doc on RunOwnershipService.
    await flushMicrotasks();
    expect(fetchMock).toHaveBeenCalledTimes(3);

    release.forEach((r) => {
      r(notFound());
    });
    const results = await Promise.all(outcomes);
    expect(results.filter((r) => r === 'resolved')).toHaveLength(3);
    expect(results.filter((r) => r === 'limited')).toHaveLength(7);
    expect(fetchMock).toHaveBeenCalledTimes(3);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-1 / SSE-BUG-006: own-org bursts stay free — the provisional hold is REFUNDED, so repeated bursts never accumulate charge', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '3';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue(ok200(ORG));

    // Four back-to-back bursts of 3 concurrent distinct own-org runs = 12
    // lookups, 4x the budget. Without the refund, burst 2 would be 429'd.
    for (let round = 0; round < 4; round++) {
      const ps = Array.from({ length: 3 }, (_, i) => s.getRunOrg(runUuid(round * 3 + i), undefined, ORG, 'busy-viewer'));
      await expect(Promise.all(ps)).resolves.toEqual([ORG, ORG, ORG]);
    }
    expect(fetchMock).toHaveBeenCalledTimes(12);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-1 / SSE-PERF-005: coalesced same-run callers charge the budget exactly ONCE — not once per caller, not zero', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '3';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    let release!: (r: MockResponse) => void;
    fetchMock.mockImplementationOnce(
      () =>
        new Promise<MockResponse>((resolve) => {
          release = resolve;
        }),
    );

    const ps = [0, 1, 2].map(() => s.getRunOrg(RUN, undefined, ORG, 'u'));
    await flushMicrotasks();
    expect(fetchMock).toHaveBeenCalledTimes(1);
    release(notFound());
    await expect(Promise.all(ps)).resolves.toEqual([null, null, null]);

    // Exactly ONE of the 3 slots was spent by those three callers: two more
    // distinct misses fit, the third does not. Three charges (one per coalesced
    // caller) would have 429'd the first of these; zero charges would have let
    // all three through.
    fetchMock.mockResolvedValue(notFound());
    await expect(s.getRunOrg(runUuid(1), undefined, ORG, 'u')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(2), undefined, ORG, 'u')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(3), undefined, ORG, 'u')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-1: a hold taken in one window is NOT refunded into the next (rollover accounting)', async () => {
    jest.useFakeTimers();
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1';
    process.env.SVC_RUN_OWNER_MISS_WINDOW_MS = '60000';
    process.env.SVC_INTERNAL_TIMEOUT_MS = '120000'; // longer than the window: the lookup is genuinely still in flight
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    const release = deferFetches(fetchMock);

    // Window 1: an own-org lookup takes a hold and is left in flight. Flush
    // microtasks so its (mocked, async) Redis INCR actually lands against
    // window 1's bucket BEFORE the clock advances — otherwise this lookup
    // would compute window 2's bucket instead, defeating the scenario.
    const slow = s.getRunOrg(runUuid(0), undefined, ORG, 'u');
    await flushMicrotasks();
    // Roll into window 2 while that hold is still outstanding.
    jest.advanceTimersByTime(61_000);
    // Window 2 spends its single slot on a real (404) miss.
    const fresh = s.getRunOrg(runUuid(1), undefined, ORG, 'u');
    await flushMicrotasks();
    expect(fetchMock).toHaveBeenCalledTimes(2);

    release[0](ok200(ORG)); // refundable, but belongs to the PREVIOUS window
    release[1](notFound()); // window 2's chargeable miss
    await expect(slow).resolves.toBe(ORG);
    await expect(fresh).resolves.toBeNull();

    // Window 2's budget is spent. A refund misapplied to window 2's counter
    // would have zeroed it and let this lookup through.
    await expect(s.getRunOrg(runUuid(2), undefined, ORG, 'u')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);
    expect(fetchMock).toHaveBeenCalledTimes(2);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    delete process.env.SVC_RUN_OWNER_MISS_WINDOW_MS;
    delete process.env.SVC_INTERNAL_TIMEOUT_MS;
  });

  // RW-POLISH-sse-3: the old in-memory design distinguished "denied by a
  // settled miss" (full window Retry-After) from "denied by an in-flight,
  // not-yet-settled hold" (a SHORT Retry-After — just long enough for that one
  // fetch to time out). The Redis-backed fixed-window counter does not track
  // that distinction (see RunOwnershipService's class-header doc for why this
  // is a deliberate, accepted simplification, not a correctness gap) — every
  // denial within a window now carries the SAME "until this bucket closes"
  // Retry-After, whether the denial came from a spent budget or a hold still
  // in flight. This test documents and pins that new, simpler behavior.
  it('RW-POLISH-sse-3: a 429 caused by an in-flight hold now carries the WINDOW-remainder Retry-After (documented simplification)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1';
    process.env.SVC_RUN_OWNER_MISS_WINDOW_MS = '60000';
    process.env.SVC_INTERNAL_TIMEOUT_MS = '5000';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    const release = deferFetches(fetchMock);

    const held = settleOutcome(s.getRunOrg(runUuid(0), undefined, ORG, 'u')); // takes the only slot, stays in flight
    const blocked = s.getRunOrg(runUuid(1), undefined, ORG, 'u').then(
      () => null,
      (e: unknown) => e,
    );
    await flushMicrotasks();
    expect(fetchMock).toHaveBeenCalledTimes(1);

    const err = await blocked;
    expect(err).toBeInstanceOf(RunOwnershipRateLimitedError);
    // Bounded by (and, since the charge happened moments ago, close to) the
    // full 60s window — NOT the old short one-fetch-timeout heuristic.
    expect((err as RunOwnershipRateLimitedError).retryAfterSeconds).toBeGreaterThan(0);
    expect((err as RunOwnershipRateLimitedError).retryAfterSeconds).toBeLessThanOrEqual(60);

    release.forEach((r) => {
      r(ok200(ORG));
    });
    await held;

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    delete process.env.SVC_RUN_OWNER_MISS_WINDOW_MS;
    delete process.env.SVC_INTERNAL_TIMEOUT_MS;
  });

  // ── runownership-1-2: infra failures must not consume the anti-probing budget ───
  //
  // Every failed lookup used to be charged identically because they all fail
  // closed to `null`. During an svc outage a legitimate viewer's EventSource
  // retry loop burned its own budget and kept receiving 429s for up to a window
  // AFTER svc recovered. Only an AUTHORITATIVE answer (404, or a 200 naming a
  // different org) is evidence about the caller; everything else is infra.

  it('runownership-1-2: an svc 5xx does NOT consume the miss budget (RES-SSE-2: now throws instead of resolving null)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: false, status: 503, json: () => Promise.resolve({}) });

    for (let i = 0; i < 5; i++) {
      await expect(s.getRunOrg(runUuid(i), undefined, ORG, 'viewer')).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    }
    expect(fetchMock).toHaveBeenCalledTimes(5);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-2: a network/fetch error does NOT consume the miss budget (RES-SSE-2: now throws; each miss retries once)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    process.env.SVC_RUN_OWNER_RETRY_DELAY_MS = '1';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockRejectedValue(new Error('ECONNREFUSED'));

    for (let i = 0; i < 5; i++) {
      await expect(s.getRunOrg(runUuid(i), undefined, ORG, 'viewer')).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    }
    expect(fetchMock).toHaveBeenCalledTimes(10); // 2 attempts (1 bounded retry) per distinct miss

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    delete process.env.SVC_RUN_OWNER_RETRY_DELAY_MS;
  });

  it('runownership-1-2: a 401 (internal-token mismatch / clock skew) does NOT consume the miss budget (RES-SSE-2: now throws instead of resolving null)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: false, status: 401, json: () => Promise.resolve({}) });

    for (let i = 0; i < 5; i++) {
      await expect(s.getRunOrg(runUuid(i), undefined, ORG, 'viewer')).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    }
    expect(fetchMock).toHaveBeenCalledTimes(5);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-2: a 200 with a malformed body (svc schema drift) does NOT consume the miss budget (RES-SSE-2: now throws instead of resolving null)', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: 123 }) });

    for (let i = 0; i < 5; i++) {
      await expect(s.getRunOrg(runUuid(i), undefined, ORG, 'viewer')).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    }
    expect(fetchMock).toHaveBeenCalledTimes(5);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-2 negative control: infra failures are free, but AUTHORITATIVE misses in the same window still add up', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);

    // Three free infra failures (RES-SSE-2: now throws instead of resolving null)...
    fetchMock.mockResolvedValue({ ok: false, status: 502, json: () => Promise.resolve({}) });
    for (let i = 0; i < 3; i++) {
      await expect(s.getRunOrg(runUuid(i), undefined, ORG, 'prober')).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    }
    // ...then real probes, which still exhaust the budget on schedule.
    fetchMock.mockResolvedValue(notFound());
    await expect(s.getRunOrg(runUuid(3), undefined, ORG, 'prober')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(4), undefined, ORG, 'prober')).resolves.toBeNull();
    await expect(s.getRunOrg(runUuid(5), undefined, ORG, 'prober')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    // A cross-org 200 is authoritative too — still chargeable after the window rolls.
    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  it('runownership-1-2 negative control: a cross-org 200 is AUTHORITATIVE and still charges', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '2';
    const s = new RunOwnershipService(logger as unknown as KFLogger, redis as unknown as Redis);
    fetchMock.mockResolvedValue(ok200(OTHER_ORG));

    await expect(s.getRunOrg(runUuid(0), undefined, ORG, 'prober')).resolves.toBe(OTHER_ORG);
    await expect(s.getRunOrg(runUuid(1), undefined, ORG, 'prober')).resolves.toBe(OTHER_ORG);
    await expect(s.getRunOrg(runUuid(2), undefined, ORG, 'prober')).rejects.toBeInstanceOf(RunOwnershipRateLimitedError);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
  });

  // ── runownership-1-3: discard unread response bodies ──────────────────────────
  //
  // With Node's global fetch (undici) a Response body that is neither read nor
  // canceled pins its socket out of the pool until GC — worst on exactly the
  // 404/non-2xx probe paths this service exists to serve.

  it('runownership-1-3: cancels the unread response body on 404', async () => {
    const cancel = jest.fn<Promise<void>, []>().mockResolvedValue(undefined);
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, body: { cancel }, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(cancel).toHaveBeenCalledTimes(1);
  });

  it('runownership-1-3: cancels the unread response body on a non-2xx', async () => {
    const cancel = jest.fn<Promise<void>, []>().mockResolvedValue(undefined);
    fetchMock.mockResolvedValueOnce({ ok: false, status: 500, body: { cancel }, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).rejects.toBeInstanceOf(RunOwnershipUnavailableError);
    expect(cancel).toHaveBeenCalledTimes(1);
  });

  it('runownership-1-3: does NOT cancel on a 200 — json() already consumes the body', async () => {
    const cancel = jest.fn<Promise<void>, []>().mockResolvedValue(undefined);
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, body: { cancel }, json: () => Promise.resolve({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).resolves.toBe(ORG);
    expect(cancel).not.toHaveBeenCalled();
  });

  it('runownership-1-3: a rejecting body.cancel() does not turn into a failed lookup or an unhandled rejection', async () => {
    const cancel = jest.fn<Promise<void>, []>().mockRejectedValue(new Error('stream already errored'));
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, body: { cancel }, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(cancel).toHaveBeenCalledTimes(1);
  });

  it('runownership-1-3: a synchronously-throwing body.cancel() (locked stream) does not fail the lookup', async () => {
    const cancel = jest.fn<Promise<void>, []>(() => {
      throw new TypeError('ReadableStream is locked');
    });
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, body: { cancel }, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(cancel).toHaveBeenCalledTimes(1);
  });

  it('runownership-1-3: tolerates a bodyless Response (body: null)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, body: null, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  // ── SEC-3: HMAC wire-format contract test ─────────────────────────────────
  //
  // The shared-helper extraction already SHIPPED: the service builds its signature
  // via `internalHmacCanonicalStringV2` from @kineticflux/shared-dto/network (the
  // SEC-3 single source of truth svc's verifier also uses). This oracle
  // deliberately re-derives the canonical string INDEPENDENTLY (mirroring
  // `svc/src/artifacts/guards/hmac-verifier.ts`) so this contract test would catch
  // a regression in the shared helper — the independence is the point, not pending
  // duplication to remove.

  it('SEC-3: produces headers that satisfy svc verifyInternalHmac semantics (SEC-3 contract)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const init = fetchMock.mock.calls[0][1];
    const headers = init.headers;
    const ts = headers['X-Internal-Timestamp'];
    const nonce = headers['X-Internal-Nonce'];
    const path = `/internal/runs/${RUN}/owner`;
    const nowSec = Math.floor(Date.now() / 1000);
    const tsNum = Number(ts);
    expect(Number.isNaN(tsNum)).toBe(false);
    expect(nowSec - tsNum).toBeLessThanOrEqual(30); // svc MAX_AGE_SEC
    expect(tsNum - nowSec).toBeLessThanOrEqual(5); // svc MAX_FUTURE_SEC
    expect(headers['X-Internal-Sig-Version']).toBe('2'); // svc rejects non-v2
    // v2 canonical: method\npath\nts\nnonce\nsha256hex(body); GET probe body is ''
    const bodyHash = createHash('sha256').update('').digest('hex');
    const expected = createHmac('sha256', TOKEN).update(`GET\n${path}\n${ts}\n${nonce}\n${bodyHash}`).digest('hex');
    expect(headers['X-Internal-Signature']).toBe(expected);
    expect(headers.Authorization).toBe(`Bearer ${TOKEN}`);
  });

  // SSE-TEST-008: bind the contract to the SHARED helper svc's verifier and the
  // runner signer also use — internalHmacCanonicalStringV2 — rather than a
  // hand-mirrored inline string. If the shared canonical format changes, this
  // test moves in lockstep with svc automatically (no manual oracle to update).
  it('SSE-TEST-008: signs the exact canonical string produced by the shared internalHmacCanonicalStringV2 helper', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const headers = fetchMock.mock.calls[0][1].headers;

    const ts = headers['X-Internal-Timestamp'];
    const nonce = headers['X-Internal-Nonce'];
    const path = `/internal/runs/${RUN}/owner`;
    const bodyHash = createHash('sha256').update('').digest('hex');

    // Reconstruct the signature using the SHARED helper (the same one svc's
    // verifier feeds its HMAC). A byte-for-byte match proves the gateway signs
    // precisely what svc will re-derive and verify.
    const canonical = internalHmacCanonicalStringV2('GET', path, ts, nonce, bodyHash);
    const expected = createHmac('sha256', TOKEN).update(canonical).digest('hex');
    expect(headers['X-Internal-Signature']).toBe(expected);
  });
});
