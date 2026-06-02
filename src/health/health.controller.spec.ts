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
});
