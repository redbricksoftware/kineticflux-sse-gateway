import { ExecutionContext, UnauthorizedException } from '@nestjs/common';
import { SseAuthGuard } from './auth.guard.js';
import { TokenValidatorService, ValidatedUser } from './tokenValidator.service.js';

const makeCtx = (headers: Record<string, string | undefined>): ExecutionContext => {
  const req: Record<string, unknown> = { headers };
  return {
    switchToHttp: () => ({ getRequest: () => req }),
  } as unknown as ExecutionContext;
};

describe('SseAuthGuard', () => {
  let guard: SseAuthGuard;
  let validator: jest.Mocked<TokenValidatorService>;

  beforeEach(() => {
    validator = { validate: jest.fn() } as unknown as jest.Mocked<TokenValidatorService>;
    guard = new SseAuthGuard(validator);
  });

  it('returns true and sets req.user on valid token', async () => {
    const user: ValidatedUser = { userId: 'user-1', organizationIds: ['org-1'] };
    validator.validate.mockResolvedValueOnce(user);

    const ctx = makeCtx({ authorization: 'Bearer valid-token' });
    const result = await guard.canActivate(ctx);

    expect(result).toBe(true);
    expect(ctx.switchToHttp().getRequest().user).toEqual(user);
    expect(validator.validate).toHaveBeenCalledWith('Bearer valid-token');
  });

  it('throws UnauthorizedException when no auth header', async () => {
    const ctx = makeCtx({});
    await expect(guard.canActivate(ctx)).rejects.toThrow(UnauthorizedException);
    expect(validator.validate).not.toHaveBeenCalled();
  });

  it('propagates UnauthorizedException from validator', async () => {
    validator.validate.mockRejectedValueOnce(new UnauthorizedException());
    const ctx = makeCtx({ authorization: 'Bearer bad-token' });
    await expect(guard.canActivate(ctx)).rejects.toThrow(UnauthorizedException);
  });
});
