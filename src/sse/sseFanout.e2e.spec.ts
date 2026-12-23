import type { Server } from 'node:http';
import { Test, type TestingModule } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import { APP_FILTER } from '@nestjs/core';
import { JwtModule, JwtService } from '@nestjs/jwt';
import type { Response } from 'express';
import request from 'supertest';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { SseFanoutController } from './sseFanout.controller.js';
import { SseAuthGuard } from '../auth/auth.guard.js';
import { TokenValidatorService } from '../auth/tokenValidator.service.js';
import { buildJwtModuleOptions } from '../auth/jwtOptions.js';
import { RunOwnershipRateLimitedError, RunOwnershipUnavailableError, RunOwnershipService } from './runOwnership.service.js';
import { SseFanoutService } from './sseFanout.service.js';
import { GlobalExceptionFilter } from '../httpException.filter.js';

// SSE-TEST-004/005/008 + SSE-SEC-002: an HTTP-level e2e of the ONLY user-facing
// route. The prior controller specs call `new SseFanoutController(...)` directly,
// which bypasses the guard decorator, the ParseUUIDPipe, and the exception filter
// — so a removed @UseGuards, a dropped ParseUUIDPipe, or a missing RBAC check
// would ship green. This drives the real NestJS request pipeline via supertest.
const TEST_SECRET = 'a'.repeat(48);
const ORG = '11111111-1111-4111-8111-111111111111';
const OTHER_ORG = '22222222-2222-4222-8222-222222222222';
const RUN = '33333333-3333-4333-8333-333333333333';
const ROUTE = (org: string, run: string): string => `/organizations/${org}/runs/${run}/events`;

interface OwnershipMock {
  getRunOrg: jest.Mock<Promise<string | null>, [flowRunId: string, requestId?: string, orgId?: string, userId?: string]>;
}
interface FanoutMock {
  subscribe: jest.Mock<Promise<void>, [runId: string, orgId: string, res: Response, expiresAtMs: number]>;
}

describe('SseFanoutController (HTTP e2e — guard + pipe + RBAC + ownership)', () => {
  let app: INestApplication;
  let jwt: JwtService;
  let ownership: OwnershipMock;
  let fanout: FanoutMock;

  const sign = (payload: object): Promise<string> => jwt.signAsync(payload, { secret: TEST_SECRET, algorithm: 'HS256', expiresIn: '15m' });
  const memberToken = (orgId: string, permissions: PermissionENUM[]): Promise<string> => sign({ sub: 'user-1', userPermissions: [{ organizationId: orgId, permissions }] });

  beforeAll(async () => {
    ownership = { getRunOrg: jest.fn<Promise<string | null>, [string, (string | undefined)?, (string | undefined)?, (string | undefined)?]>().mockResolvedValue(ORG) };
    fanout = {
      subscribe: jest.fn<Promise<void>, [string, string, Response, number]>((_runId, _orgId, res) => {
        // Happy path: everything upstream passed — end a 200 so supertest doesn't hang on the SSE stream.
        res.statusCode = 200;
        res.end();
        return Promise.resolve();
      }),
    };
    const mockLogger = new KFLoggerMock();

    const moduleRef: TestingModule = await Test.createTestingModule({
      imports: [JwtModule.register(buildJwtModuleOptions('production', TEST_SECRET))],
      controllers: [SseFanoutController],
      providers: [
        SseAuthGuard,
        TokenValidatorService,
        { provide: RunOwnershipService, useValue: ownership },
        { provide: SseFanoutService, useValue: fanout },
        { provide: KFLogger, useValue: mockLogger },
        { provide: APP_FILTER, useClass: GlobalExceptionFilter },
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.init();
    jwt = moduleRef.get(JwtService);
  });

  afterAll(async () => {
    await app.close();
  });

  beforeEach(() => {
    ownership.getRunOrg.mockClear();
    fanout.subscribe.mockClear();
    ownership.getRunOrg.mockResolvedValue(ORG);
  });

  // ── SSE-TEST-004: the @UseGuards(SseAuthGuard) is actually bound ─────────────
  it('401 when the Authorization header is absent (guard is wired)', async () => {
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .expect(401);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('401 for a token signed with the wrong secret', async () => {
    const wrong = new JwtService({ secret: 'the-wrong-secret-value-32-chars-min' });
    const token = await wrong.signAsync({ sub: 'user-1', userPermissions: [{ organizationId: ORG, permissions: [PermissionENUM.FLOW_READ] }] }, { secret: 'the-wrong-secret-value-32-chars-min', algorithm: 'HS256' });
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(401);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  // ── SSE-SEC-002: RBAC permission check (not just membership) ──────────────────
  it('403 for an org member WITHOUT FLOW_READ (RBAC enforced, not bare membership)', async () => {
    const token = await memberToken(ORG, []); // member of ORG but no FLOW_READ
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(403);
    expect(ownership.getRunOrg).not.toHaveBeenCalled(); // RBAC denies before the ownership lookup
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('403 for a valid token that is not a member of the URL org', async () => {
    const token = await memberToken(OTHER_ORG, [PermissionENUM.FLOW_READ]); // FLOW_READ, but for a different org
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(403);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  // ── Run↔org ownership gate ────────────────────────────────────────────────────
  it('403 when the run does not belong to the URL org (ownership mismatch)', async () => {
    ownership.getRunOrg.mockResolvedValue(OTHER_ORG); // run owned by a different org
    const token = await memberToken(ORG, [PermissionENUM.FLOW_READ]);
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(403);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('403 when the run is genuinely unknown (ownership authoritatively resolves null)', async () => {
    // getRunOrg resolving null (not throwing) means svc answered AUTHORITATIVELY
    // that no such run exists (a real 404) — this stays a 403, indistinguishable
    // from a real cross-org denial by design (both are legitimate "not yours").
    ownership.getRunOrg.mockResolvedValue(null);
    const token = await memberToken(ORG, [PermissionENUM.FLOW_READ]);
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(403);
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  // ── RES-SSE-2: svc-outage 403 was indistinguishable from a real denial ───────
  // Before this fix, a network error/timeout/non-2xx from svc's ownership
  // endpoint ALSO resolved getRunOrg to `null`, so an svc outage 403'd new
  // streams exactly like a genuine "not your run" denial. RunOwnershipService
  // now throws RunOwnershipUnavailableError for that non-authoritative case
  // instead of resolving null, and the controller must map it to a
  // distinguishable 503 + Retry-After (mirroring the existing 429 pattern for
  // RunOwnershipRateLimitedError below) so the browser's EventSource backs off
  // and retries instead of treating this like a permanent authorization denial.
  it('503 with Retry-After (NOT 403) when the ownership lookup could not be completed authoritatively (svc outage)', async () => {
    ownership.getRunOrg.mockRejectedValueOnce(new RunOwnershipUnavailableError(5_000));
    const token = await memberToken(ORG, [PermissionENUM.FLOW_READ]);
    const resp = await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(503);
    expect(resp.headers['retry-after']).toBe('5');
    expect(ownership.getRunOrg).toHaveBeenCalledWith(RUN, undefined, ORG, 'user-1');
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('200 and subscribes when FLOW_READ + run↔org ownership both pass', async () => {
    const token = await memberToken(ORG, [PermissionENUM.FLOW_READ]);
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(200);
    expect(ownership.getRunOrg).toHaveBeenCalledWith(RUN, undefined, ORG, 'user-1');
    expect(fanout.subscribe).toHaveBeenCalledWith(RUN, ORG, expect.anything(), jwt.decode<{ exp: number }>(token).exp * 1000);
  });

  // ── SSE-SEC-006 / SSE-BUG-006 / SSE-ARCH-007: rate-limited → 429, not 403 ─────
  it('429 with Retry-After (NOT 403) when the ownership miss-rate limiter trips', async () => {
    ownership.getRunOrg.mockRejectedValueOnce(new RunOwnershipRateLimitedError(45_000));
    const token = await memberToken(ORG, [PermissionENUM.FLOW_READ]);
    const resp = await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(429);
    expect(resp.headers['retry-after']).toBe('45');
    expect(ownership.getRunOrg).toHaveBeenCalledWith(RUN, undefined, ORG, 'user-1');
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  // ── SSE-TEST-005: ParseUUIDPipe on orgId/flowRunId ───────────────────────────
  it('400 for a non-UUID orgId, before the ownership lookup (ParseUUIDPipe)', async () => {
    const token = await memberToken('not-a-uuid', [PermissionENUM.FLOW_READ]);
    await request(app.getHttpServer() as Server)
      .get(ROUTE('not-a-uuid', RUN))
      .set('Authorization', `Bearer ${token}`)
      .expect(400);
    expect(ownership.getRunOrg).not.toHaveBeenCalled();
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });

  it('400 for a non-UUID flowRunId, before the ownership lookup (ParseUUIDPipe)', async () => {
    const token = await memberToken(ORG, [PermissionENUM.FLOW_READ]);
    await request(app.getHttpServer() as Server)
      .get(ROUTE(ORG, 'not-a-uuid-run'))
      .set('Authorization', `Bearer ${token}`)
      .expect(400);
    expect(ownership.getRunOrg).not.toHaveBeenCalled();
    expect(fanout.subscribe).not.toHaveBeenCalled();
  });
});
