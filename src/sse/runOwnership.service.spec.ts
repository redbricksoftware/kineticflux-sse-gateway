import { createHmac } from 'crypto';
import { RunOwnershipService } from './runOwnership.service.js';

function makeLogger() {
  return { log: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() } as any;
}

const ORG = '11111111-1111-1111-1111-111111111111';
const RUN = '33333333-3333-3333-3333-333333333333';
const TOKEN = 'super-internal-token';
const BASE = 'https://svc.internal:3000';

describe('RunOwnershipService', () => {
  let logger: ReturnType<typeof makeLogger>;
  let service: RunOwnershipService;
  let fetchMock: jest.Mock;

  beforeEach(() => {
    logger = makeLogger();
    process.env.SVC_INTERNAL_URL = BASE;
    process.env.SVC_INTERNAL_TOKEN = TOKEN;
    fetchMock = jest.fn();
    (globalThis as any).fetch = fetchMock;
    service = new RunOwnershipService(logger);
  });

  afterEach(() => {
    delete process.env.SVC_INTERNAL_URL;
    delete process.env.SVC_INTERNAL_TOKEN;
    delete (globalThis as any).fetch;
    jest.restoreAllMocks();
  });

  it('returns the organizationId from a 200 response', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: async () => ({ organizationId: ORG }) });
    await expect(service.getRunOrg(RUN)).resolves.toBe(ORG);
  });

  it('calls the /internal/runs/:id/owner path on SVC_INTERNAL_URL', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: async () => ({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe(`${BASE}/internal/runs/${RUN}/owner`);
    expect(init.method).toBe('GET');
  });

  it('sends a Bearer SVC_INTERNAL_TOKEN and a valid v1 HMAC signature', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: async () => ({ organizationId: ORG }) });
    await service.getRunOrg(RUN);
    const init = fetchMock.mock.calls[0][1];
    const headers = init.headers as Record<string, string>;

    expect(headers.Authorization).toBe(`Bearer ${TOKEN}`);
    const ts = headers['X-Internal-Timestamp'];
    const path = `/internal/runs/${RUN}/owner`;
    const expected = createHmac('sha256', TOKEN).update(`GET\n${path}\n${ts}`).digest('hex');
    expect(headers['X-Internal-Signature']).toBe(expected);
    // timestamp is a recent unix-seconds value
    expect(Math.abs(Number(ts) - Math.floor(Date.now() / 1000))).toBeLessThan(5);
  });

  it('returns null on 404 (run not found)', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 404, json: async () => ({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  it('fails closed (null) on a non-2xx response', async () => {
    fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json: async () => ({}) });
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
  });

  it('fails closed (null) on a network/fetch error', async () => {
    fetchMock.mockRejectedValueOnce(new Error('ECONNREFUSED'));
    await expect(service.getRunOrg(RUN)).resolves.toBeNull();
    expect(logger.warn).toHaveBeenCalled();
  });

  it('fails closed (null) when the body has no string organizationId', async () => {
    fetchMock.mockResolvedValueOnce({ ok: true, status: 200, json: async () => ({ organizationId: 123 }) });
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
    const slowService = new RunOwnershipService(logger);
    // Resolve only when the signal fires abort, mimicking fetch honoring AbortController.
    fetchMock.mockImplementationOnce(
      (_url: string, init: { signal: AbortSignal }) =>
        new Promise((_resolve, reject) => {
          init.signal.addEventListener('abort', () => reject(new Error('aborted')));
        }),
    );
    await expect(slowService.getRunOrg(RUN)).resolves.toBeNull();
    delete process.env.SVC_INTERNAL_TIMEOUT_MS;
  });
});
