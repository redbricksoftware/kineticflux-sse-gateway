import { Module } from '@nestjs/common';
import { HealthController } from './health/health.controller';
import { TokenValidatorService } from './auth/tokenValidator.service';

@Module({
  controllers: [HealthController],
  providers: [TokenValidatorService],
})
export class AppModule {}
