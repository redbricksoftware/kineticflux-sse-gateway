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
      // Verifies HMAC signature + expiry locally with svc's JWT_ACCESS_SECRET (svc's access-token secret).
      // SSE-GW-4: No `issuer`/`audience` verified here because svc does not stamp
      // those claims on access tokens (confirmed in auth.service.ts buildSession).
      // The dedicated-secret separation (JWT_ACCESS_SECRET ≠ JWT_REFRESH_SECRET) is
      // the primary control. When svc adds iss/aud, add verifyAsync options here.
      payload = await this.jwt.verifyAsync<AccessTokenClaims>(token);
    } catch {
      throw new UnauthorizedException();
    }

    const userId = payload.sub;
    if (!userId) throw new UnauthorizedException();

    // The access token carries one userPermissions entry per org the user has an
    // active membership in. NULL organizationId is the platform-level bucket and
    // never matches a real org route param, so it is filtered out.
    // SSE-GW-5 (membership staleness): org membership is baked into the JWT at
    // sign time and is NOT re-verified mid-stream. A revoked membership continues
    // to be honored until the access token expires. svc defaults access-token TTL
    // to 15 minutes (JWT_ACCESS_EXPIRES_IN, svc/src/auth/auth.module.ts). The
    // run↔org ownership gate in the controller (SseFanoutController line 28) is the
    // authoritative boundary — this check is defense-in-depth for user↔org binding.
    // If the TTL is ever increased beyond 15 min, add a lightweight mid-stream
    // re-check (e.g. on each heartbeat tick via the /internal channel).
    const organizationIds = (payload.userPermissions ?? []).map((e) => e.organizationId).filter((id): id is string => typeof id === 'string' && id.length > 0);

    return { userId, organizationIds };
  }
}
