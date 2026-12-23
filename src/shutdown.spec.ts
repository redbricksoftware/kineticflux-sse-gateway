import type { AddressInfo } from 'node:net';
import type { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { JwtService } from '@nestjs/jwt';
import { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { nestFactoryOptions } from './appBootstrap.js';
import { runEventsChannel } from './constants.js';
import { COMMAND_REDIS, SUBSCRIBER_REDIS } from './redis/tokens.js';
import { RunOwnershipService } from './sse/runOwnership.service.js';

const SECRET = 'a'.repeat(48);
const ORG = '11111111-1111-4111-8111-111111111111';
const RUN = '33333333-3333-4333-8333-333333333333';

/** As much of ioredis as the app uses. Like the real one, it refuses everything after `quit`. */
class FakeRedis {
  status = 'ready';
  readonly slots = new Set<string>();
  private readonly onMessage: ((channel: string, message: string) => void)[] = [];

  on(event: string, listener: (channel: string, message: string) => void): this {
    if (event === 'message') this.onMessage.push(listener);
    return this;
  }
  publish(channel: string, message: string): void {
    if (this.status === 'ready') this.onMessage.forEach((listener) => listener(channel, message));
  }
  subscribe = (): Promise<number> => this.run(() => 1);
  unsubscribe = (): Promise<number> => this.run(() => 0);
  /** Takes a while, as over a network. */
  zrem = async (_key: string, id: string): Promise<number> => {
    await new Promise((resolve) => setTimeout(resolve, 50));
    return this.run(() => Number(this.slots.delete(id)));
  };
  quit = (): Promise<string> =>
    this.run(() => {
      this.status = 'end';
      return 'OK';
    });
  disconnect(): void {
    this.status = 'end';
  }
  multi(): object {
    const transaction = {
      zremrangebyscore: () => transaction,
      zadd: (_key: string, _score: number, id: string) => {
        this.slots.add(id);
        return transaction;
      },
      zcard: () => transaction,
      expire: () => transaction,
      exec: () => this.run(() => [null, null, [null, this.slots.size]]),
    };
    return transaction;
  }
  private run<T>(answer: () => T): Promise<T> {
    if (this.status === 'end') return Promise.reject(new Error('Connection is closed.'));
    return Promise.resolve(answer());
  }
}

describe('shutdown with an open stream (sse-gateway-002-01, sse-gateway-003-02, sse-gateway-004-01)', () => {
  const [subscriber, command] = [new FakeRedis(), new FakeRedis()];
  const logger = new KFLoggerMock();
  let app: INestApplication;
  let stream: ReadableStreamDefaultReader<Uint8Array>;

  const readUntil = async (text: string): Promise<string> => {
    let seen = '';
    while (!seen.includes(text)) {
      const { done, value } = await stream.read();
      if (done) throw new Error(`the stream ended without ${text}: ${seen}`);
      seen += Buffer.from(value).toString();
    }
    return seen;
  };

  beforeAll(async () => {
    process.env.JWT_ACCESS_SECRET = SECRET;
    process.env.SHUTDOWN_DRAIN_MS = '600';
    // Reads the secret when it is loaded.
    const { AppModule } = await import('./app.module.js');
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(KFLogger)
      .useValue(logger)
      .overrideProvider(SUBSCRIBER_REDIS)
      .useValue(subscriber)
      .overrideProvider(COMMAND_REDIS)
      .useValue(command)
      .overrideProvider(RunOwnershipService)
      .useValue({ getRunOrg: () => Promise.resolve(ORG) })
      .compile();
    app = moduleRef.createNestApplication(nestFactoryOptions());
    await app.listen(0, '127.0.0.1');
    const token = await new JwtService({}).signAsync({ sub: 'user-1', userPermissions: [{ organizationId: ORG, permissions: [PermissionENUM.FLOW_READ] }] }, { secret: SECRET, algorithm: 'HS256', expiresIn: '15m' });
    const { port } = (app.getHttpServer() as { address(): AddressInfo }).address();
    const res = await fetch(`http://127.0.0.1:${port}/organizations/${ORG}/runs/${RUN}/events`, { headers: { Authorization: `Bearer ${token}` } });
    stream = (res.body as ReadableStream<Uint8Array>).getReader();
    await readUntil('retry:');
  });
  afterAll(() => {
    delete process.env.JWT_ACCESS_SECRET;
    delete process.env.SHUTDOWN_DRAIN_MS;
  });

  it('an event of 3 MB and those right after it reach a viewer that reads (sse-gateway-004-04)', async () => {
    const publish = (event: object): void => subscriber.publish(runEventsChannel(RUN), JSON.stringify({ type: 'log', runId: RUN, ...event }));
    publish({ message: 'x'.repeat(3 * 1024 * 1024) });
    publish({ message: 'second' });
    publish({ message: 'third' });
    const seen = await readUntil('third');
    expect(seen.length).toBeGreaterThan(3 * 1024 * 1024);
    expect(seen).toContain('second');
  });

  it('events still arrive while it drains, the slot is given back, and only then is Redis left', async () => {
    expect(command.slots.size).toBe(1);

    const closed = app.close();
    await readUntil('gateway-shutdown');
    subscriber.publish(runEventsChannel(RUN), JSON.stringify({ type: 'vertex-built', runId: RUN }));
    await readUntil('vertex-built');
    // The viewer stays to the end of the window.
    await closed;

    expect(command.slots.size).toBe(0);
    expect([subscriber.status, command.status]).toEqual(['end', 'end']);
    expect(logger.calls.filter((c) => c.level === 'error')).toEqual([]);
  });
});
