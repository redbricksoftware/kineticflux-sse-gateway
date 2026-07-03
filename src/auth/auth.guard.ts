import { CanActivate, ExecutionContext, Injectable, UnauthorizedException } from '@nestjs/common';
import type { Request } from 'express';
import { TokenValidatorService, type ValidatedUser } from './tokenValidator.service.js';

/** The Express request after this guard runs: it attaches the validated user.
 * Exported so consumers (SseFanoutController) share this one producer/consumer
 * contract instead of re-deriving the intersection inline (SSE-ARCH-012). */
export type AuthenticatedRequest = Request & { user?: ValidatedUser };

@Injectable()
export class SseAuthGuard implements CanActivate {
  constructor(private readonly validator: TokenValidatorService) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const req = context.switchToHttp().getRequest<AuthenticatedRequest>();
    const auth = req.headers.authorization;
    if (!auth) throw new UnauthorizedException();
    req.user = await this.validator.validate(auth);
    return true;
  }
}
