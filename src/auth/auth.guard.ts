import { CanActivate, ExecutionContext, Injectable, UnauthorizedException } from '@nestjs/common';
import { TokenValidatorService } from './tokenValidator.service.js';

@Injectable()
export class SseAuthGuard implements CanActivate {
  constructor(private readonly validator: TokenValidatorService) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const req = context.switchToHttp().getRequest();
    const auth = req.headers['authorization'];
    if (!auth) throw new UnauthorizedException();
    req.user = await this.validator.validate(auth);
    return true;
  }
}
