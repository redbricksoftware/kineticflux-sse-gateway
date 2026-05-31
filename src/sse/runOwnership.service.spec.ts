import { createHmac } from 'node:crypto';
import type { KFLogger } from '@kineticflux/logger';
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

  it('sends a Bearer SVC_INTERNAL_TOKEN and a valid v1 HMAC signature', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: () => Promise.resolve({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const init = fetchMock.mock.calls[0][1];
    const headers = init.headers;

    expect(headers.Authorization).toBe(`Bearer ${TOKEN}`);
    const ts = headers['X-Internal-Timestamp'];
    const path = `/internal/runs/${RUN}/owner`;
    const expected = createHmac('sha256', TOKEN).update(`GET\n${path}\n${ts}`).digest('hex');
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
});
