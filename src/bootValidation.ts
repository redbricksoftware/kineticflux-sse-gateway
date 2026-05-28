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
