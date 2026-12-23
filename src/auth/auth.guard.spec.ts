import { ExecutionContext, UnauthorizedException } from '@nestjs/common';
import { SseAuthGuard } from './auth.guard.js';
import { TokenValidatorService, ValidatedUser } from './tokenValidator.service.js';

interface RequestWithUser {
  headers: Record<string, string | undefined>;
  user?: ValidatedUser;
}

const makeCtx = (headers: Record<string, string | undefined>): { ctx: ExecutionContext; req: RequestWithUser } => {
  const req: RequestWithUser = { headers };
  const ctx = {
    switchToHttp: () => ({ getRequest: () => req }),
  } as unknown as ExecutionContext;
  return { ctx, req };
};

describe('SseAuthGuard', () => {
  let guard: SseAuthGuard;
  let validate: jest.Mock<Promise<ValidatedUser>, [authHeader: string]>;
  let validator: TokenValidatorService;

  beforeEach(() => {
    validate = jest.fn<Promise<ValidatedUser>, [authHeader: string]>();
    validator = { validate } as unknown as TokenValidatorService;
    guard = new SseAuthGuard(validator);
  });

  it('returns true and sets req.user on valid token', async () => {
    const user: ValidatedUser = { userId: 'user-1', expiresAtMs: 1, userPermissions: [{ organizationId: 'org-1', permissions: [] }] };
    validate.mockResolvedValueOnce(user);

    const { ctx, req } = makeCtx({ authorization: 'Bearer valid-token' });
    const result = await guard.canActivate(ctx);

    expect(result).toBe(true);
    expect(req.user).toEqual(user);
    expect(validate).toHaveBeenCalledWith('Bearer valid-token');
  });

  it('throws UnauthorizedException when no auth header', async () => {
    const { ctx } = makeCtx({});
    await expect(guard.canActivate(ctx)).rejects.toThrow(UnauthorizedException);
    expect(validate).not.toHaveBeenCalled();
  });

  it('propagates UnauthorizedException from validator', async () => {
    validate.mockRejectedValueOnce(new UnauthorizedException());
    const { ctx } = makeCtx({ authorization: 'Bearer bad-token' });
    await expect(guard.canActivate(ctx)).rejects.toThrow(UnauthorizedException);
  });
});
