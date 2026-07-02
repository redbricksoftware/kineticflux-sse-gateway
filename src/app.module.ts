import { Module } from '@nestjs/common';
import { APP_FILTER } from '@nestjs/core';
import { JwtModule } from '@nestjs/jwt';
import { KFLoggerModule } from '@kineticflux/logger';
import type { Redis } from 'ioredis';
import { HealthController } from './health/health.controller.js';
import { TokenValidatorService } from './auth/tokenValidator.service.js';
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
    JwtModule.register({
      // Verifies svc-issued ACCESS tokens. Secret MUST equal svc's JWT_ACCESS_SECRET
      // (svc auth.module ACCESS_TOKEN_SECRET_INJECT). The 'dev-access-secret' default
      // is applied ONLY in development (mirrors svc's dev value so local SSE works
      // without extra env); prod/staging fall through to undefined, and
      // validateJwtAccessSecret has already thrown before listen() in those envs.
      // Refresh tokens use a DIFFERENT secret (JWT_REFRESH_SECRET) so they can never
      // be replayed here.
      secret: process.env.JWT_ACCESS_SECRET ?? (process.env.NODE_ENV === 'development' ? 'dev-access-secret' : undefined),
      // Security assumption (SSE-GW-4): svc does NOT stamp `iss` or `aud` on access
      // tokens (confirmed: auth.service.ts signAsync only carries sub/username/
      // tokenVersion/userPermissions/expiresIn). Until svc adds those claims, adding
      // `issuer`/`audience` here would reject every valid token. The dedicated-secret
      // separation (JWT_ACCESS_SECRET != JWT_REFRESH_SECRET) is the primary control
      // preventing cross-type token replay. When svc starts stamping iss/aud, add
      // `issuer` and `audience` fields below alongside algorithms to tighten the gate.
      verifyOptions: { algorithms: ['HS256'] }, // SEC-4: pin algorithm; add issuer/audience once svc stamps them
    }),
  ],
  controllers: [HealthController, SseFanoutController],
  providers: [
    TokenValidatorService,
    SseFanoutService,
    OrgSlotAccountingService,
    RunOwnershipService,
    ...redisProviders,
    // Registered solely for its onModuleDestroy hook (quits Redis on shutdown) — nothing injects it.
    {
      provide: RedisLifecycle,
      inject: [SUBSCRIBER_REDIS, COMMAND_REDIS],
      useFactory: (s: Redis, c: Redis) => new RedisLifecycle(s, c),
    },
    { provide: APP_FILTER, useClass: GlobalExceptionFilter },
  ],
})
export class AppModule {}
