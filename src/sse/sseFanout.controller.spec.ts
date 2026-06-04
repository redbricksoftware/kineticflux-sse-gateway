import { ForbiddenException } from '@nestjs/common';
import type { Request, Response } from 'express';
import { SseFanoutController } from './sseFanout.controller.js';
import type { SseFanoutService } from './sseFanout.service.js';
import type { RunOwnershipService } from './runOwnership.service.js';

function makeReq(user: { userId: string; organizationIds: string[] }): Request {
  return { user, headers: {} } as unknown as Request;
}

const res = {} as Response;

describe('SseFanoutController (CRIT-G1: run↔org ownership gate)', () => {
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

  it('rejects when the user is not a member of the URL org (existing membership check)', async () => {
    const req = makeReq({ userId: 'u1', organizationIds: [orgB] });
    await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);
    expect(ownership.getRunOrg).not.toHaveBeenCalled();
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('rejects (403) and does NOT subscribe when the run belongs to another org', async () => {
    // User is a legitimate member of org-A, but the run belongs to org-B.
    const req = makeReq({ userId: 'u1', organizationIds: [orgA] });
    ownership.getRunOrg.mockResolvedValueOnce(orgB);

    await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);

    expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('rejects (403) and does NOT subscribe when the run does not exist (null org)', async () => {
    const req = makeReq({ userId: 'u1', organizationIds: [orgA] });
    ownership.getRunOrg.mockResolvedValueOnce(null);

    await expect(controller.stream(orgA, runId, req, res)).rejects.toBeInstanceOf(ForbiddenException);
    expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('subscribes when the run belongs to the same org (no regression)', async () => {
    const req = makeReq({ userId: 'u1', organizationIds: [orgA] });
    ownership.getRunOrg.mockResolvedValueOnce(orgA);

    await controller.stream(orgA, runId, req, res);

    expect(ownership.getRunOrg).toHaveBeenCalledWith(runId, undefined, orgA);
    expect(fanout.subscribe).toHaveBeenCalledWith(runId, orgA, res);
  });
});
