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
export function validateSvcInternalUrl(
  rawUrl: string | undefined,
  nodeEnv = process.env.NODE_ENV,
): void {
  if (nodeEnv === 'development') return; // local dev keeps http://localhost
  if (!rawUrl) throw new Error('SVC_INTERNAL_URL is required outside development');
  assertPublicUrlSync(rawUrl, 'SVC_INTERNAL_URL', { allowedSchemes: new Set(['https:']) });
}

/**
 * Requires JWT_SECRET outside development. The gateway verifies access tokens
 * locally with this HMAC key (the same `JWT_SECRET` svc signs them with), so a
 * missing/empty secret must fail boot rather than silently accepting unsigned
 * tokens. Local dev may run without it (no real tokens to verify).
 */
export function validateJwtSecret(
  secret: string | undefined,
  nodeEnv = process.env.NODE_ENV,
): void {
  if (nodeEnv === 'development') return;
  if (!secret) throw new Error('JWT_SECRET is required outside development');
}

/**
 * Requires SVC_INTERNAL_TOKEN outside development. The gateway uses it to call
 * svc's internal run-ownership endpoint (`GET /internal/runs/:id/owner`) to gate
 * SSE subscriptions by run↔org ownership (security audit CRIT-G1). With no token
 * the run-ownership check fails closed (every subscription 403s), so a missing
 * token in a real deployment is a misconfiguration that must fail boot rather
 * than silently break streaming. Local dev may run without it.
 */
export function validateSvcInternalToken(
  token: string | undefined,
  nodeEnv = process.env.NODE_ENV,
): void {
  if (nodeEnv === 'development') return;
  if (!token || token.trim().length === 0) {
    throw new Error('SVC_INTERNAL_TOKEN is required outside development (run-ownership check)');
  }
}

/**
 * Parses + requires CORS_ALLOWED_ORIGINS outside development. Returns the
 * trimmed, non-empty origin list (empty in dev). No '*' reflection.
 */
export function requireCorsOrigins(
  raw: string | undefined,
  nodeEnv = process.env.NODE_ENV,
): string[] {
  const origins = (raw ?? '').split(',').map((s) => s.trim()).filter(Boolean);
  if (nodeEnv !== 'development' && origins.length === 0) {
    throw new Error('CORS_ALLOWED_ORIGINS must be set outside development');
  }
  return origins;
}
