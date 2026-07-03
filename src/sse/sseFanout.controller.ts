import { Controller, ForbiddenException, Get, Param, ParseUUIDPipe, Req, Res, UseGuards } from '@nestjs/common';
import type { Request, Response } from 'express';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { SseAuthGuard, type AuthenticatedRequest } from '../auth/auth.guard.js';
import { evaluateUserPermissions } from '../auth/permissionEvaluator.js';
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
    const user = (req as AuthenticatedRequest).user;
    // 1. RBAC (SSE-ARCH-001): caller must hold FLOW_READ for the URL org — the
    // same permission svc's RunEventsController requires on the identical
    // route (@RequirePermissions(PermissionENUM.FLOW_READ), see
    // svc/src/runEvents/controllers/runEvents.controller.ts). Before this fix
    // the gateway only checked org membership, so a user svc would 403 (e.g. a
    // restricted/billing-only role lacking FLOW_READ) could still stream run
    // events here. evaluateUserPermissions honors platform-scoped
    // (organizationId: null) grants and the SUPER_ADMIN_SUPER_ADMIN wildcard
    // the same way svc's evaluator does, so a platform admin who passes svc's
    // gate also passes here. Fails closed: no user or no FLOW_READ grant for
    // this org denies.
    if (!user || !evaluateUserPermissions(user, orgId, { requireAny: [PermissionENUM.FLOW_READ] })) {
      throw new ForbiddenException();
    }

    // 2. Run↔org binding (CRIT-G1): the run must actually belong to that org.
    // The membership check alone let an org-A member stream an org-B run by
    // supplying org-B's run UUID. Resolve the run's owner authoritatively (svc
    // DB via the internal channel) and reject on mismatch / unknown run. This
    // runs BEFORE subscribe so no SSE headers are committed on rejection.
    // SSE-QUAL-017/SSE-SEC-014: narrow instead of casting away Express's
    // string | string[] | undefined header type — a client sending x-request-id
    // twice would otherwise forward a string[] into the internal X-Request-Id
    // header. Only a plain string is threaded through for log correlation.
    const rawRequestId = req.headers?.['x-request-id'];
    const requestId = typeof rawRequestId === 'string' ? rawRequestId : undefined;
    const runOrg = await this.runOwnership.getRunOrg(flowRunId, requestId, orgId);
    if (runOrg === null || runOrg !== orgId) throw new ForbiddenException();

    await this.fanout.subscribe(flowRunId, orgId, res);
  }
}
