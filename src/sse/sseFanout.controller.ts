import { Controller, ForbiddenException, Get, Param, ParseUUIDPipe, Req, Res, UseGuards } from '@nestjs/common';
import type { Request, Response } from 'express';
import { SseAuthGuard } from '../auth/auth.guard.js';
import type { ValidatedUser } from '../auth/tokenValidator.service.js';
import { RunOwnershipService } from './runOwnership.service.js';
import { SseFanoutService } from './sseFanout.service.js';

@Controller('organizations/:orgId/runs/:flowRunId/events')
@UseGuards(SseAuthGuard)
export class SseFanoutController {
  constructor(
    private readonly fanout: SseFanoutService,
    private readonly runOwnership: RunOwnershipService,
  ) {}

  @Get()
  async stream(@Param('orgId', new ParseUUIDPipe()) orgId: string, @Param('flowRunId', new ParseUUIDPipe()) flowRunId: string, @Req() req: Request, @Res() res: Response): Promise<void> {
    const user = (req as Request & { user?: ValidatedUser }).user;
    // 1. User↔org binding: caller must be a member of the URL org.
    if (!user || !user.organizationIds.includes(orgId)) throw new ForbiddenException();

    // 2. Run↔org binding (CRIT-G1): the run must actually belong to that org.
    // The membership check alone let an org-A member stream an org-B run by
    // supplying org-B's run UUID. Resolve the run's owner authoritatively (svc
    // DB via the internal channel) and reject on mismatch / unknown run. This
    // runs BEFORE subscribe so no SSE headers are committed on rejection.
    const requestId = req.headers?.['x-request-id'] as string | undefined;
    const runOrg = await this.runOwnership.getRunOrg(flowRunId, requestId, orgId);
    if (runOrg === null || runOrg !== orgId) throw new ForbiddenException();

    await this.fanout.subscribe(flowRunId, orgId, res);
  }
}
