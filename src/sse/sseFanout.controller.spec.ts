import { ForbiddenException } from '@nestjs/common';
import type { Request, Response } from 'express';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { SseFanoutController } from './sseFanout.controller.js';
import type { SseFanoutService } from './sseFanout.service.js';
import type { RunOwnershipService } from './runOwnership.service.js';
import type { UserPermissionEntry } from '../auth/permissionEvaluator.js';

function makeReq(user: { userId: string; userPermissions: UserPermissionEntry[] }): Request {
  return { user, headers: {} } as unknown as Request;
}

const res = {} as Response;

describe('SseFanoutController', () => {
  const orgA = '11111111-1111-1111-1111-111111111111';
  const orgB = '22222222-2222-2222-2222-222222222222';
  const runId = '33333333-3333-3333-3333-333333333333';

  let fanout: { subscribe: jest.Mock };
  let ownership: { getRunOrg: jest.Mock };
  let controller: SseFanoutController;

  beforeEach(() => {
    fanout = { subscribe: jest.fn().mockResolvedValue(undefined) };
    ownership = { getRunOrg: jest.fn() };
    controller = new SseFanoutController(fanout as unknown as SseFanoutService, ownership as unknown as RunOwnershipService);
  });

  describe('RBAC gate (SSE-ARCH-001): FLOW_READ for the URL org', () => {
    it('rejects (403) an org member who lacks FLOW_READ for the URL org', async () => {
      const req = makeReq({ userId: 'u1', userPermissions: [{ organizationId: orgA, permissions: [] }] });
      await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);
      expect(ownership.getRunOrg).not.toHaveBeenCalled();
      expect(fanout.subscribe).not.toHaveBeenCalled();
    });

    it('rejects (403) a user with no entry at all for the URL org', async () => {
      const req = makeReq({ userId: 'u1', userPermissions: [{ organizationId: orgB, permissions: [PermissionENUM.FLOW_READ] }] });
      await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);
      expect(ownership.getRunOrg).not.toHaveBeenCalled();
    });

    it('rejects (403) when req.user is missing entirely (guard bypass/misconfiguration fails closed)', async () => {
      const req = { user: undefined, headers: {} } as unknown as Request;
      await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);
      expect(ownership.getRunOrg).not.toHaveBeenCalled();
    });

    it('allows an org member holding FLOW_READ for the URL org (subject to the ownership gate)', async () => {
      const req = makeReq({ userId: 'u1', userPermissions: [{ organizationId: orgA, permissions: [PermissionENUM.FLOW_READ] }] });
      ownership.getRunOrg.mockResolvedValueOnce(orgA);

      await controller.stream(orgA, runId, req, res);

      expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
      expect(fanout.subscribe).toHaveBeenCalledWith(runId, orgA, res);
    });

    it('honors a platform-scoped (organizationId: null) FLOW_READ grant for any org', async () => {
      const req = makeReq({ userId: 'platform-admin', userPermissions: [{ organizationId: null, permissions: [PermissionENUM.FLOW_READ] }] });
      ownership.getRunOrg.mockResolvedValueOnce(orgA);

      await controller.stream(orgA, runId, req, res);

      expect(fanout.subscribe).toHaveBeenCalledWith(runId, orgA, res);
    });

    it('honors the SUPER_ADMIN_SUPER_ADMIN wildcard even without an explicit FLOW_READ grant', async () => {
      const req = makeReq({ userId: 'super-admin', userPermissions: [{ organizationId: orgA, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] }] });
      ownership.getRunOrg.mockResolvedValueOnce(orgA);

      await controller.stream(orgA, runId, req, res);

      expect(fanout.subscribe).toHaveBeenCalledWith(runId, orgA, res);
    });
  });

  describe('run↔org ownership gate (CRIT-G1)', () => {
    const flowReadForOrgA = { userId: 'u1', userPermissions: [{ organizationId: orgA, permissions: [PermissionENUM.FLOW_READ] }] };

    it('rejects (403) and does NOT subscribe when the run belongs to another org', async () => {
      const req = makeReq(flowReadForOrgA);
      ownership.getRunOrg.mockResolvedValueOnce(orgB);

      await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);

      expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
      expect(fanout.subscribe).not.toHaveBeenCalled();
    });

    it('rejects (403) and does NOT subscribe when the run does not exist (null org)', async () => {
      const req = makeReq(flowReadForOrgA);
      ownership.getRunOrg.mockResolvedValueOnce(null);

      await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);
      expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
      expect(fanout.subscribe).not.toHaveBeenCalled();
    });

    it('subscribes when the run belongs to the same org (no regression)', async () => {
      const req = makeReq(flowReadForOrgA);
      ownership.getRunOrg.mockResolvedValueOnce(orgA);

      await controller.stream(orgA, runId, req, res);

      expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
      expect(fanout.subscribe).toHaveBeenCalledWith(runId, orgA, res);
    });
  });
});
