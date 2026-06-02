import { Module } from '@nestjs/common';
import { APP_FILTER } from '@nestjs/core';
import { JwtModule } from '@nestjs/jwt';
import { KFLoggerModule } from '@kineticflux/logger';
import type { Redis } from 'ioredis';
import { HealthController } from './health/health.controller.js';
import { TokenValidatorService } from './auth/tokenValidator.service.js';
import { SseFanoutService } from './sse/sseFanout.service.js';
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
      verifyOptions: { algorithms: ['HS256'] }, // SEC-4: pin algorithm
    }),
  ],
  controllers: [HealthController, SseFanoutController],
  providers: [
    TokenValidatorService,
    SseFanoutService,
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
