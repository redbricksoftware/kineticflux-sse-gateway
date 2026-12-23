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
  /** When the access token expires. A stream must not outlive it (sse-gateway-001-01). */
  expiresAtMs: number;
}

/** Shape of the svc access-token payload we rely on (accessToken.strategy.ts). */
interface AccessTokenClaims {
  sub?: string;
  exp?: number;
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
    // svc gives every access token an expiry, and verifyAsync lets one without it through.
    if (!userId || typeof payload.exp !== 'number') throw new UnauthorizedException();

    // The access token carries one userPermissions entry per scope: one per org
    // the user has an active membership/grant in, plus an optional platform-level
    // entry (organizationId: null). SSE-ARCH-001: the FULL entry (including its
    // `permissions` codes) is preserved here — NOT just organizationId — so
    // SseFanoutController can require FLOW_READ via evaluateUserPermissions,
    // consistently with svc's identical route. Null-org (platform) entries are
    // kept, not filtered out: evaluateUserPermissions treats them as applying to
    // every org, matching svc's semantics.
    // SSE-GW-5 / SSE-SEC-001 / SSE-ARCH-002 (verification-scope gap): validate()
    // checks ONLY the JWT signature + expiry. It deliberately does NOT replicate
    // the two additional checks svc's AccessTokenStrategy.validate performs
    // (svc/src/auth/strategies/accessToken.strategy.ts): (1) findActiveById — a
    // DEACTIVATED user is rejected there; and (2) tokenVersion — svc's hard
    // force-revocation mechanism (password change / logout-all / suspected token
    // theft) bumps the DB tokenVersion, and svc rejects any token whose
    // tokenVersion claim no longer matches. Consequences the operator must know:
    //   - a REVOKED-via-tokenVersion or DEACTIVATED account can still open NEW SSE
    //     streams on the gateway until the access token expires (svc defaults the
    //     TTL to 15 min, JWT_ACCESS_EXPIRES_IN), even though every other svc
    //     surface rejects it immediately; and
    //   - a membership/permission revoked after issuance is likewise honored
    //     until expiry.
    // The run↔org ownership gate in the controller remains the authoritative
    // run↔org boundary; this check is defense-in-depth for user↔org/permission
    // binding. ENFORCEMENT of the tokenVersion/active-user checks is DEFERRED: it
    // needs a lightweight svc `/internal` endpoint (e.g. GET
    // /internal/users/:id/token-version, cacheable like RunOwnershipService) that
    // does not exist yet — a cross-repo (svc) change. Until then the gap is
    // bounded by keeping the access-token TTL short; if the TTL is ever raised
    // beyond ~15 min, that endpoint + a mid-stream re-check (e.g. on each
    // heartbeat tick) become required, not optional.
    const userPermissions: UserPermissionEntry[] = (payload.userPermissions ?? [])
      .filter((e): e is { organizationId: string | null; permissions?: PermissionENUM[] } => !!e && (e.organizationId === null || (typeof e.organizationId === 'string' && e.organizationId.length > 0)))
      .map((e) => ({ organizationId: e.organizationId, permissions: Array.isArray(e.permissions) ? e.permissions : [] }));

    return { userId, userPermissions, expiresAtMs: payload.exp * 1000 };
  }
}
