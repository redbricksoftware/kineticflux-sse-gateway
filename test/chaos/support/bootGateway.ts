import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { INestApplication } from '@nestjs/common';
import { Test, type TestingModule } from '@nestjs/testing';
import { JwtService } from '@nestjs/jwt';
import { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';

export interface BootedGateway {
  app: INestApplication;
  moduleRef: TestingModule;
  /** Real listening port (`app.listen(0)`), for the raw SSE client. */
  port: number;
  server: Server;
  /** Captured logs — the gateway's own degraded/reconnect evidence. */
  logger: KFLoggerMock;
  close(): Promise<void>;
}

/**
 * Boots the REAL AppModule in-process against whatever `process.env` currently
 * says, then `listen(0)` so scenarios get a genuine TCP port to stream from.
 *
 * `main.ts` is deliberately NOT used: it calls `process.exit` on a boot failure
 * and installs global process guards, neither of which belongs inside a jest
 * worker. Everything main.ts wires that these scenarios depend on — the DI
 * graph, the guards/pipes/filter, the Redis clients, shutdown hooks — comes
 * from AppModule + the two calls below.
 *
 * KFLogger is swapped for KFLoggerMock so the tier's output stays readable AND
 * so a scenario can assert on what the gateway logged (e.g. the ioredis
 * reconnect WARN) rather than only on client-visible effects.
 */
export async function bootGateway(): Promise<BootedGateway> {
  // Imported lazily: app.module.ts captures JWT_ACCESS_SECRET at module-eval
  // time (see chaosEnv.ts) and redisClients.provider reads STREAM_REDIS_URL at
  // provider-factory time, so the import must happen after the caller's env is
  // in place.
  const { AppModule } = await import('../../../src/app.module.js');

  const logger = new KFLoggerMock();
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(KFLogger)
    .useValue(logger)
    .compile();

  const app = moduleRef.createNestApplication();
  // enableShutdownHooks() is what wires SseFanoutService.beforeApplicationShutdown;
  // app.close() below therefore exercises the real RES-SSE-4a drain path.
  app.enableShutdownHooks();
  await app.init();
  await app.listen(0);

  const server = app.getHttpServer() as Server;
  const port = (server.address() as AddressInfo).port;

  return {
    app,
    moduleRef,
    port,
    server,
    logger,
    close: async () => {
      await app.close();
    },
  };
}

/** Mints an access token in svc's shape, signed with the tier's JWT_ACCESS_SECRET. */
export function signAccessToken(orgId: string, permissions: PermissionENUM[] = [PermissionENUM.FLOW_READ], userId = 'chaos-user-1'): Promise<string> {
  const secret = process.env.JWT_ACCESS_SECRET;
  if (!secret) throw new Error('signAccessToken: JWT_ACCESS_SECRET is unset (chaosEnv.ts should have set it)');
  return new JwtService({ secret }).signAsync({ sub: userId, userPermissions: [{ organizationId: orgId, permissions }] }, { secret, algorithm: 'HS256', expiresIn: '15m' });
}

export const streamRoute = (orgId: string, flowRunId: string): string => `/organizations/${orgId}/runs/${flowRunId}/events`;
