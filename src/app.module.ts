import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { HealthController } from './health/health.controller';
import { TokenValidatorService } from './auth/tokenValidator.service';
import { SseFanoutService, SUBSCRIBER_REDIS } from './sse/sseFanout.service';
import { SseFanoutController } from './sse/sseFanout.controller';

@Module({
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
  ],
})
export class AppModule {}
