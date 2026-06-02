import { Module } from '@nestjs/common';
import { JwtModule } from '@nestjs/jwt';
import { KFLoggerModule } from '@kineticflux/logger';
import { Redis } from 'ioredis';
import { HealthController } from './health/health.controller.js';
import { TokenValidatorService } from './auth/tokenValidator.service.js';
import { SseFanoutService, SUBSCRIBER_REDIS, COMMAND_REDIS } from './sse/sseFanout.service.js';
import { RunOwnershipService } from './sse/runOwnership.service.js';
import { SseFanoutController } from './sse/sseFanout.controller.js';

@Module({
  imports: [
    KFLoggerModule.forRoot({ service: 'sse-gateway' }),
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
    {
      provide: SUBSCRIBER_REDIS,
      useFactory: () => {
        const url = process.env.STREAM_REDIS_URL ?? process.env.REDIS_URL ?? 'redis://localhost:6379';
        return new Redis(url, { maxRetriesPerRequest: null, lazyConnect: false });
      },
    },
    {
      provide: COMMAND_REDIS,
      useFactory: () => {
        const url = process.env.STREAM_REDIS_URL ?? process.env.REDIS_URL ?? 'redis://localhost:6379';
        return new Redis(url, { maxRetriesPerRequest: null, lazyConnect: false });
      },
    },
  ],
})
export class AppModule {}
