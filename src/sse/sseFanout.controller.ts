import { Controller, ForbiddenException, Get, Param, Req, Res, UseGuards } from '@nestjs/common';
import type { Request, Response } from 'express';
import { SseAuthGuard } from '../auth/auth.guard.js';
import { SseFanoutService } from './sseFanout.service.js';

@Controller('organizations/:orgId/runs/:flowRunId/events')
@UseGuards(SseAuthGuard)
export class SseFanoutController {
  constructor(private readonly fanout: SseFanoutService) {}

  @Get()
  async stream(
    @Param('orgId') orgId: string,
    @Param('flowRunId') flowRunId: string,
    @Req() req: Request,
    @Res() res: Response,
  ): Promise<void> {
    const user = (req as any).user as { userId: string; organizationIds: string[] };
    if (!user.organizationIds.includes(orgId)) throw new ForbiddenException();
    await this.fanout.subscribe(flowRunId, orgId, res);
  }
}
