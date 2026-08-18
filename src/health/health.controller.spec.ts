import { ServiceUnavailableException } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { HealthController } from './health.controller.js';

/** Typed Redis mock — only the surface the controller touches. */
type RedisMock = Pick<Redis, 'ping'> & { ping: jest.Mock };

function makeRedisMock(): RedisMock {
  return { ping: jest.fn() };
}

describe('HealthController', () => {
  let redisMock: RedisMock;
  let controller: HealthController;

  beforeEach(() => {
    redisMock = makeRedisMock();
    controller = new HealthController(redisMock as unknown as Redis);
  });

  describe('GET /health', () => {
    it('returns { status: "ok" }', () => {
      expect(controller.check()).toEqual({ status: 'ok' });
    });
  });

  describe('GET /ready', () => {
    it('returns { status: "ok" } when Redis ping resolves', async () => {
      redisMock.ping.mockResolvedValue('PONG');
      await expect(controller.ready()).resolves.toEqual({ status: 'ok' });
    });

    it('throws ServiceUnavailableException when Redis ping rejects', async () => {
      redisMock.ping.mockRejectedValue(new Error('connection refused'));
      await expect(controller.ready()).rejects.toThrow(ServiceUnavailableException);
    });
  });

  // ── RES-SSE-3: /ready also reflects svc reachability ─────────────────────
  // Before this, /ready only PINGed Redis — a pod could report healthy while
  // svc was down and every NEW subscription 403'd via RunOwnershipUnavailableError.
  describe('GET /ready — svc reachability (RES-SSE-3)', () => {
    let fetchMock: jest.Mock;

    beforeEach(() => {
      redisMock.ping.mockResolvedValue('PONG');
      fetchMock = jest.fn();
      globalThis.fetch = fetchMock;
    });

    afterEach(() => {
      delete process.env.SVC_INTERNAL_URL;
      delete process.env.SVC_HEALTH_TIMEOUT_MS;
      (globalThis as { fetch?: typeof fetch }).fetch = undefined;
      jest.useRealTimers();
    });

    it('skips the svc check (and never calls fetch) when SVC_INTERNAL_URL is unset (dev-only path)', async () => {
      delete process.env.SVC_INTERNAL_URL;
      await expect(controller.ready()).resolves.toEqual({ status: 'ok' });
      expect(fetchMock).not.toHaveBeenCalled();
    });

    it('returns ok when Redis pings and svc GET /health resolves 2xx', async () => {
      process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000';
      fetchMock.mockResolvedValue({ ok: true, status: 200, body: { cancel: () => Promise.resolve() } });

      await expect(controller.ready()).resolves.toEqual({ status: 'ok' });
      const [url, init] = fetchMock.mock.calls[0] as [URL, { method: string }];
      expect(url.toString()).toBe('https://svc.internal:3000/health');
      expect(init.method).toBe('GET');
    });

    it('throws ServiceUnavailableException("svc not reachable") on a network error', async () => {
      process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000';
      fetchMock.mockRejectedValue(new Error('ECONNREFUSED'));

      await expect(controller.ready()).rejects.toThrow(ServiceUnavailableException);
      await expect(controller.ready()).rejects.toThrow('svc not reachable');
    });

    it('throws ServiceUnavailableException on a non-2xx svc response', async () => {
      process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000';
      fetchMock.mockResolvedValue({ ok: false, status: 503, body: { cancel: () => Promise.resolve() } });

      await expect(controller.ready()).rejects.toThrow(ServiceUnavailableException);
    });

    it('never leaks the configured svc URL/host in the thrown error message', async () => {
      process.env.SVC_INTERNAL_URL = 'https://svc-internal.private-net:3000';
      fetchMock.mockRejectedValue(new Error('ECONNREFUSED'));

      await expect(controller.ready()).rejects.toThrow(ServiceUnavailableException);
      try {
        await controller.ready();
        throw new Error('expected controller.ready() to throw');
      } catch (err) {
        expect((err as Error).message).not.toContain('svc-internal.private-net');
      }
    });

    it('times out and throws ServiceUnavailableException when svc health hangs past SVC_HEALTH_TIMEOUT_MS', async () => {
      process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000';
      process.env.SVC_HEALTH_TIMEOUT_MS = '10';
      fetchMock.mockImplementation(
        (_url: URL, init: { signal: AbortSignal }) =>
          new Promise((_resolve, reject) => {
            init.signal.addEventListener('abort', () => reject(new Error('aborted')));
          }),
      );

      await expect(controller.ready()).rejects.toThrow(ServiceUnavailableException);
    });

    it('reports redis-unavailable (not svc-not-reachable) and never calls svc when Redis ping fails first', async () => {
      redisMock.ping.mockRejectedValue(new Error('redis down'));
      process.env.SVC_INTERNAL_URL = 'https://svc.internal:3000';

      await expect(controller.ready()).rejects.toThrow('redis unavailable');
      expect(fetchMock).not.toHaveBeenCalled();
    });
  });
});
