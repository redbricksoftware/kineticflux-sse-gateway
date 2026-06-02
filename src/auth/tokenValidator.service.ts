import { Injectable, UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';

export interface ValidatedUser {
  userId: string;
  /** Orgs the user holds an active membership in (from the access token's userPermissions). */
  organizationIds: string[];
}

/** Shape of the svc access-token payload we rely on (accessToken.strategy.ts). */
interface AccessTokenClaims {
  sub?: string;
  userPermissions?: Array<{ organizationId: string | null }>;
}

@Injectable()
export class TokenValidatorService {
  constructor(private readonly jwt: JwtService) {}

  async validate(authHeader: string): Promise<ValidatedUser> {
    if (!/^Bearer [A-Za-z0-9\-._~+/]+=*$/.test(authHeader)) {
      throw new UnauthorizedException();
    }
    const token = authHeader.slice('Bearer '.length);

    let payload: AccessTokenClaims;
    try {
      // Verifies HMAC signature + expiry locally with the shared JWT_ACCESS_SECRET (svc's access-token secret).
      payload = await this.jwt.verifyAsync<AccessTokenClaims>(token);
    } catch {
      throw new UnauthorizedException();
    }

    const userId = payload.sub;
    if (!userId) throw new UnauthorizedException();

    // The access token carries one userPermissions entry per org the user has an
    // active membership in. NULL organizationId is the platform-level bucket and
    // never matches a real org route param, so it is filtered out.
    const organizationIds = (payload.userPermissions ?? []).map((e) => e.organizationId).filter((id): id is string => typeof id === 'string' && id.length > 0);

    return { userId, organizationIds };
  }
}
