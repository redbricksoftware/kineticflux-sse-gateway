import { Module } from '@nestjs/common';
import { APP_FILTER } from '@nestjs/core';
import { JwtModule } from '@nestjs/jwt';
import { KFLoggerModule } from '@kineticflux/logger';
import type { Redis } from 'ioredis';
import { HealthController } from './health/health.controller.js';
import { TokenValidatorService } from './auth/tokenValidator.service.js';
import { buildJwtModuleOptions } from './auth/jwtOptions.js';
import { SseFanoutService } from './sse/sseFanout.service.js';
import { OrgSlotAccountingService } from './sse/orgSlotAccounting.service.js';
import { SUBSCRIBER_REDIS, COMMAND_REDIS } from './redis/tokens.js';
import { RunOwnershipService } from './sse/runOwnership.service.js';
import { SseFanoutController } from './sse/sseFanout.controller.js';
import { GlobalExceptionFilter } from './httpException.filter.js';
import { redisProviders, RedisLifecycle } from './redis/redisClients.provider.js';
import { SERVICE_NAME } from './constants.js';

@Module({
  imports: [
    KFLoggerModule.forRoot({ service: SERVICE_NAME }),
    // Verifies svc-issued ACCESS tokens. The options (HS256 algorithm pin +
    // dev-secret fallback) live in buildJwtModuleOptions so they are unit-tested
    // (SSE-TEST-001) — inlined here they had zero coverage. Refresh tokens use a
    // DIFFERENT secret (JWT_REFRESH_SECRET) so they can never be replayed here.
    JwtModule.register(buildJwtModuleOptions()),
  ],
  controllers: [HealthController, SseFanoutController],
  providers: [
    TokenValidatorService,
    SseFanoutService,
    OrgSlotAccountingService,
    RunOwnershipService,
    ...redisProviders,
    // Registered solely for its onApplicationShutdown hook (quits Redis on shutdown) — nothing injects it.
    {
      provide: RedisLifecycle,
      inject: [SUBSCRIBER_REDIS, COMMAND_REDIS],
      useFactory: (s: Redis, c: Redis) => new RedisLifecycle(s, c),
    },
    { provide: APP_FILTER, useClass: GlobalExceptionFilter },
  ],
})
export class AppModule {}
