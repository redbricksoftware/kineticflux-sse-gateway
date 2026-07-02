import { Injectable, UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import type { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import type { UserPermissionEntry } from './permissionEvaluator.js';

export interface ValidatedUser {
  userId: string;
  /**
   * Raw per-scope permission entries from the access token (SSE-ARCH-001).
   * organizationId: null = platform-level grant, applying to every org — see
   * evaluateUserPermissions in permissionEvaluator.ts, which callers must use
   * to check a specific permission rather than reading this array directly.
   */
  userPermissions: UserPermissionEntry[];
}

/** Shape of the svc access-token payload we rely on (accessToken.strategy.ts). */
interface AccessTokenClaims {
  sub?: string;
  userPermissions?: Array<{ organizationId: string | null; permissions?: PermissionENUM[] }>;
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

    // The access token carries one userPermissions entry per scope: one per org
    // the user has an active membership/grant in, plus an optional platform-level
    // entry (organizationId: null). SSE-ARCH-001: the FULL entry (including its
    // `permissions` codes) is preserved here — NOT just organizationId — so
    // SseFanoutController can require FLOW_READ via evaluateUserPermissions,
    // consistently with svc's identical route. Null-org (platform) entries are
    // kept, not filtered out: evaluateUserPermissions treats them as applying to
    // every org, matching svc's semantics.
    // SSE-GW-5 (permission staleness): these grants are baked into the JWT at
    // sign time and are NOT re-verified mid-stream. A revoked membership or
    // permission continues to be honored until the access token expires. svc
    // defaults access-token TTL to 15 minutes (JWT_ACCESS_EXPIRES_IN,
    // svc/src/auth/auth.module.ts). The run↔org ownership gate in the controller
    // is the authoritative boundary for run↔org binding — this check is
    // defense-in-depth for user↔org/permission binding. If the TTL is ever
    // increased beyond 15 min, add a lightweight mid-stream re-check (e.g. on
    // each heartbeat tick via the /internal channel).
    const userPermissions: UserPermissionEntry[] = (payload.userPermissions ?? [])
      .filter((e): e is { organizationId: string | null; permissions?: PermissionENUM[] } => !!e && (e.organizationId === null || (typeof e.organizationId === 'string' && e.organizationId.length > 0)))
      .map((e) => ({ organizationId: e.organizationId, permissions: Array.isArray(e.permissions) ? e.permissions : [] }));

    return { userId, userPermissions };
  }
}
