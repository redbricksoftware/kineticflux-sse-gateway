import { assertPublicUrlSync } from '@kineticflux/shared-dto/network';

/**
 * Validates SVC_INTERNAL_URL: required + HTTPS + non-loopback in non-dev.
 *
 * SVC_INTERNAL_URL is an internal/cluster address and MAY legitimately resolve
 * to a private/cluster IP, so this is NOT the full reject-all-private SSRF
 * posture used for user-supplied URLs. We use only the helper's
 * scheme + parse + loopback guarantees (the sync variant does not resolve DNS,
 * so RFC-1918 hostnames pass). Local dev keeps `http://localhost`.
 */
export function validateSvcInternalUrl(rawUrl: string | undefined, nodeEnv = process.env.NODE_ENV): void {
  if (nodeEnv === 'development') return; // local dev keeps http://localhost
  if (!rawUrl) throw new Error('SVC_INTERNAL_URL is required outside development');
  assertPublicUrlSync(rawUrl, 'SVC_INTERNAL_URL', { allowedSchemes: new Set(['https:']) });
}

/**
 * Requires JWT_ACCESS_SECRET outside development. The gateway verifies svc-issued
 * access tokens locally with this HMAC key — it MUST equal svc's JWT_ACCESS_SECRET
 * (svc/src/auth/auth.module.ts → ACCESS_TOKEN_SECRET_INJECT). A missing/empty secret
 * must fail boot rather than silently rejecting every token. Local dev may run without
 * it (the gateway defaults to svc's 'dev-access-secret' dev value — see app.module.ts).
 */
export function validateJwtAccessSecret(secret: string | undefined, nodeEnv = process.env.NODE_ENV): void {
  if (nodeEnv === 'development') return;
  if (!secret) throw new Error('JWT_ACCESS_SECRET is required outside development');
}

/**
 * Requires SVC_INTERNAL_TOKEN outside development. The gateway uses it to call
 * svc's internal run-ownership endpoint (`GET /internal/runs/:id/owner`) to gate
 * SSE subscriptions by run↔org ownership (security audit CRIT-G1). With no token
 * the run-ownership check fails closed (every subscription 403s), so a missing
 * token in a real deployment is a misconfiguration that must fail boot rather
 * than silently break streaming. Local dev may run without it.
 */
export function validateSvcInternalToken(token: string | undefined, nodeEnv = process.env.NODE_ENV): void {
  if (nodeEnv === 'development') return;
  if (!token || token.trim().length === 0) {
    throw new Error('SVC_INTERNAL_TOKEN is required outside development (run-ownership check)');
  }
}

/**
 * Validates a numeric environment variable at boot-time. Returns the parsed value
 * when valid, or throws if the value is non-empty and non-finite-positive.
 *
 * Used to guard tuning vars (heartbeat/idle/timeout/rate-limit env) so a typo'd
 * value causes a clear boot failure rather than a silent NaN-interval busy-loop.
 *
 * SSE-GW-7/SSE-GW-11: numeric env validation at boot.
 */
export function validateNumericEnv(name: string, value: string | undefined, defaultVal: number): number {
  if (value === undefined || value === '') return defaultVal;
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) {
    throw new Error(`${name} must be a positive finite number, got: ${JSON.stringify(value)}`);
  }
  return n;
}

/**
 * Parses + requires CORS_ALLOWED_ORIGINS outside development. Returns the
 * trimmed, non-empty origin list (empty in dev). No '*' reflection.
 */
export function requireCorsOrigins(raw: string | undefined, nodeEnv = process.env.NODE_ENV): string[] {
  const origins = (raw ?? '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  if (nodeEnv !== 'development' && origins.length === 0) {
    throw new Error('CORS_ALLOWED_ORIGINS must be set outside development');
  }
  return origins;
}
