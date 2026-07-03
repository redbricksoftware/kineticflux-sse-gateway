import { createHash, createHmac } from 'node:crypto';
import type { KFLogger } from '@kineticflux/logger';
import { internalHmacCanonicalStringV2 } from '@kineticflux/shared-dto/network';
import { RunOwnershipService } from './runOwnership.service.js';

/** Jest-mocked subset of KFLogger the service touches (warn/error). */
interface LoggerMock {
  log: jest.Mock;
  info: jest.Mock;
  warn: jest.Mock;
  error: jest.Mock;
  debug: jest.Mock;
}

function makeLogger(): LoggerMock {
  return { log: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() };
}

/** Minimal Response shape the service reads off a fetch result. */
interface MockResponse {
  ok: boolean;
  status: number;
  json: () => Promise<unknown>;
}
type FetchMock = jest.Mock<Promise<MockResponse>, [url: string, init: { method: string; headers: Record<string, string>; signal: AbortSignal }]>;

const ORG = '11111111-1111-1111-1111-111111111111';
const RUN = '33333333-3333-3333-3333-333333333333';
const RUN2 = '44444444-4444-4444-4444-444444444444';
const TOKEN = 'super-internal-token';
const BASE = 'https://svc.internal:3000';

describe('RunOwnershipService', () => {
  let logger: LoggerMock;
  let service: RunOwnershipService;
  let fetchMock: FetchMock;

  beforeEach(() => {
    logger = makeLogger();
    process.env.SVC_INTERNAL_URL = BASE;
    process.env.SVC_INTERNAL_TOKEN = TOKEN;
    fetchMock = jest.fn() as FetchMock;
    globalThis.fetch = fetchMock as unknown as typeof fetch;
    service = new RunOwnershipService(logger as unknown as KFLogger);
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

  it('returns null on 404 (run not found)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  it('fails closed (null) on a non-2xx response', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  it('fails closed (null) on a network/fetch error', async () => {
    fetchMock.mockRejectedValueOnce(new Error('ECONNREFUSED'));
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(logger.warn).toHaveBeenCalled();
  });

  it('fails closed (null) when the body has no string organizationId', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: 123 }) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  it('fails closed (null) and does NOT fetch when SVC_INTERNAL_URL/TOKEN are unset', async () => {
    delete process.env.SVC_INTERNAL_URL;
    delete process.env.SVC_INTERNAL_TOKEN;
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalled();
  });

  it('aborts the request after the configured timeout', async () => {
    process.env.SVC_INTERNAL_TIMEOUT_MS = '10';
    const slowService = new RunOwnershipService(logger as unknown as KFLogger);
    // Resolve only when the signal fires abort, mimicking fetch honoring AbortController.
    fetchMock.mockImplementationOnce(
      (_url, init) =>
        new Promise<MockResponse>((_resolve, reject) => {
          init.signal.addEventListener('abort', () => reject(new Error('aborted')));
        }),
    );
    await expect(slowService.getRunOrg(RUN)).resolves.toBeNull();
    delete process.env.SVC_INTERNAL_TIMEOUT_MS;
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

  // ── OWN-2: SVC_INTERNAL_URL origin validation ─────────────────────────────

  it('OWN-2: returns null + logs error + does NOT fetch when SVC_INTERNAL_URL has a path component', async () => {
    process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000/api';
    const pathService = new RunOwnershipService(logger as unknown as KFLogger);

    await expect(pathService.getRunOrg(RUN)).resolves.toBeNull();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('path component'), expect.objectContaining({ baseUrl: 'https://svc.internal:3000/api' }));
  });

  it('OWN-2: fails closed (null, no fetch, no throw) when SVC_INTERNAL_URL is not a parseable URL', async () => {
    process.env.SVC_INTERNAL_URL = 'not a url';
    const badService = new RunOwnershipService(logger as unknown as KFLogger);

    // Must resolve to null (fail-closed) — not reject — so the controller returns 403, not 500.
    await expect(badService.getRunOrg(RUN)).resolves.toBeNull();
    expect(fetchMock).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('not a valid URL'), expect.objectContaining({ baseUrl: 'not a url' }));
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
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('clock skew'), expect.objectContaining({ status: 401 }));
    // Must NOT log the generic non-2xx message for 401
    expect(logger.warn).not.toHaveBeenCalledWith('Run-ownership check returned non-2xx', expect.anything());
  });

  it('OWN-4: logs generic non-2xx warn for non-401 errors (e.g. 500)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: () => Promise.resolve({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(logger.warn).toHaveBeenCalledWith('Run-ownership check returned non-2xx', expect.objectContaining({ status: 500 }));
  });

  // ── SSE-GW-7: per-org miss-rate limiter ──────────────────────────────────
  it('SSE-GW-7: suppresses fetch after maxMissesPerWindow distinct non-owned UUIDs from same org', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '5';
    process.env.SVC_RUN_OWNER_MISS_WINDOW_MS = '60000';
    const limitedService = new RunOwnershipService(logger as unknown as KFLogger);

    // Each call returns 404 (cache miss each time since each UUID is distinct).
    fetchMock.mockResolvedValue({ ok: false, status: 404, json: () => Promise.resolve({}) });

    const orgId = 'org-probe-1111-1111-1111-111111111111';
    const results: Array<string | null> = [];
    for (let i = 0; i < 25; i++) {
      const uuid = `${i.toString().padStart(8, '0')}-0000-0000-0000-000000000000`;
      results.push(await limitedService.getRunOrg(uuid, undefined, orgId));
    }

    // Fetch should have been called at most maxMissesPerWindow (5) times.
    expect(fetchMock).toHaveBeenCalledTimes(5);

    // All 25 results should be null (either 404 or rate-limited → null).
    expect(results.every((r) => r === null)).toBe(true);

    delete process.env.SVC_RUN_OWNER_MAX_MISSES;
    delete process.env.SVC_RUN_OWNER_MISS_WINDOW_MS;
  });

  it('SSE-GW-7: cache-miss rate-limit does NOT apply to positive cache hits', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1'; // only 1 miss allowed
    const strictService = new RunOwnershipService(logger as unknown as KFLogger);
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });

    const orgId = 'org-cached-1111-1111-1111-111111111111';
    // First call: cache miss → fetch allowed (1st miss).
    const first = await strictService.getRunOrg(RUN, undefined, orgId);
    expect(first).toBe(ORG);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Second call for same UUID: cache HIT → limiter not checked, no fetch.
    const second = await strictService.getRunOrg(RUN, undefined, orgId);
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
    await Promise.resolve();

    resolveFetch({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);

    expect(fetchMock).toHaveBeenCalledTimes(1); // ONE svc call, not three
    expect([r1, r2, r3]).toEqual([ORG, ORG, ORG]);
  });

  it('SSE-PERF-005: concurrent same-run viewers charge the miss-rate limiter once, not once per caller', async () => {
    process.env.SVC_RUN_OWNER_MAX_MISSES = '1'; // only ONE miss allowed per window
    const s = new RunOwnershipService(logger as unknown as KFLogger);
    let resolveFetch!: (r: MockResponse) => void;
    fetchMock.mockImplementationOnce(
      () =>
        new Promise<MockResponse>((resolve) => {
          resolveFetch = resolve;
        }),
    );

    // Three concurrent viewers of the SAME run. Without coalescing the 2nd/3rd
    // each charge the limiter and get rate-limited to null; with coalescing the
    // single fetch is charged once and all three receive the org.
    const ps = [s.getRunOrg(RUN, undefined, ORG), s.getRunOrg(RUN, undefined, ORG), s.getRunOrg(RUN, undefined, ORG)];
    await Promise.resolve();
    resolveFetch({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    const results = await Promise.all(ps);

    expect(results).toEqual([ORG, ORG, ORG]);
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

  // ── SSE-TEST-003: storeCache eviction (expired sweep + hard-cap clear) ────────
  it('SSE-TEST-003: sweeps expired entries on insert so the cache does not grow unbounded', async () => {
    jest.useFakeTimers();
    // RUN → negative entry (short 5s TTL).
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: () => Promise.resolve({}) });
    await service.getRunOrg(RUN, undefined, ORG);
    expect(service.cacheEntryCount).toBe(1);

    // Advance past the negative TTL so RUN's entry is now expired.
    jest.advanceTimersByTime(6000);

    // Inserting a second run must SWEEP the expired RUN entry (delete it), not just
    // bypass it on read — so the map size stays bounded.
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN2, undefined, ORG);
    expect(service.cacheEntryCount).toBe(1); // only RUN2 remains; RUN was swept
  });

  it('SSE-TEST-003: clears the cache when it is still at the hard cap after the sweep', async () => {
    process.env.SVC_RUN_OWNER_CACHE_MAX_SIZE = '3';
    const s = new RunOwnershipService(logger as unknown as KFLogger);
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });

    // Fill to the cap with 3 distinct, unexpired runs.
    for (let i = 0; i < 3; i++) {
      const uuid = `${i.toString().padStart(8, '0')}-0000-0000-0000-000000000000`;
      await s.getRunOrg(uuid, undefined, ORG);
    }
    expect(s.cacheEntryCount).toBe(3);

    // A 4th insert: sweep finds nothing expired, so the cache is still at cap → it
    // is cleared entirely (cold cache preferred over unbounded growth), then the
    // 4th entry is stored.
    await s.getRunOrg('aaaaaaaa-0000-0000-0000-000000000000', undefined, ORG);
    expect(s.cacheEntryCount).toBe(1);

    delete process.env.SVC_RUN_OWNER_CACHE_MAX_SIZE;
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
