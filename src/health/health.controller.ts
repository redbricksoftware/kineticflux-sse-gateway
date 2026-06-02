import { Controller, Get, Inject, ServiceUnavailableException } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { COMMAND_REDIS } from '../sse/sseFanout.service.js';

@Controller()
export class HealthController {
  constructor(@Inject(COMMAND_REDIS) private readonly redis: Redis) {}

  @Get('health')
  check(): { status: string } {
    return { status: 'ok' };
  }

  @Get('ready')
  async ready(): Promise<{ status: string }> {
    try {
      await this.redis.ping();
      return { status: 'ok' };
    } catch {
      throw new ServiceUnavailableException('redis unavailable');
    }
  }
}
