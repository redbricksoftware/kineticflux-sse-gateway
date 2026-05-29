import { Module } from '@nestjs/common';
import { JwtModule } from '@nestjs/jwt';
import { KFLoggerModule } from '@kineticflux/logger';
import Redis from 'ioredis';
import { HealthController } from './health/health.controller';
import { TokenValidatorService } from './auth/tokenValidator.service';
import { SseFanoutService, SUBSCRIBER_REDIS, COMMAND_REDIS } from './sse/sseFanout.service';
import { SseFanoutController } from './sse/sseFanout.controller';

@Module({
  imports: [
    KFLoggerModule.forRoot({ service: 'sse-gateway' }),
    JwtModule.register({ secret: process.env.JWT_SECRET }),
  ],
  controllers: [HealthController, SseFanoutController],
  providers: [
    TokenValidatorService,
    SseFanoutService,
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
