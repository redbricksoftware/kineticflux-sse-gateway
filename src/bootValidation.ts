import { assertPublicUrlSync } from '@kineticflux/shared-dto/network';
import { isProductionLike } from '@kineticflux/shared-dto/env/isProductionLike';

/**
 * Secret-quality bar shared with svc (svc/src/auth/services/authStartupAssertions.ts).
 * Kept in sync by hand because shared-dto exposes no JWT-secret helper yet; if one is
 * added there, both svc and the gateway should consume it so they can never diverge on
 * what counts as an acceptable JWT_ACCESS_SECRET (XC-jwt-cors-cookies-F4 fix direction).
 */
const KNOWN_BAD_JWT_LITERALS: ReadonlySet<string> = new Set(['changeme', 'dev-access-secret', 'dev-refresh-secret', 'local-dev-access-secret', 'local-dev-refresh-secret']);

const MIN_JWT_SECRET_LENGTH = 32;

/**
 * Validates SVC_INTERNAL_URL: required + HTTPS + non-loopback in non-dev.
 *
 * SVC_INTERNAL_URL is an internal/cluster address and MAY legitimately resolve
 * to a private/cluster IP, so this is NOT the full reject-all-private SSRF
 * posture used for user-supplied URLs. We use only the helper's
 * scheme + parse + loopback guarantees (the sync variant does not resolve DNS,
 * so RFC-1918 hostnames pass). Local dev keeps `http://localhost`.
 *
 * SSE-QUAL-004: also enforce the path-less (origin-only) constraint at boot.
 * RunOwnershipService.getRunOrg fails closed on any SVC_INTERNAL_URL whose
 * pathname !== '/' (a path would be discarded when the ownership path is joined),
 * so a path-bearing value would otherwise boot green and then 403 every single
 * subscription. Fail loudly at boot like every other misconfig instead; the
 * request-time check stays as defense-in-depth.
 */
export function validateSvcInternalUrl(rawUrl: string | undefined, nodeEnv = process.env.NODE_ENV): void {
  if (nodeEnv === 'development') return; // local dev keeps http://localhost
  if (!rawUrl) throw new Error('SVC_INTERNAL_URL is required outside development');
  assertPublicUrlSync(rawUrl, 'SVC_INTERNAL_URL', { allowedSchemes: new Set(['https:']) });
  // assertPublicUrlSync already parsed+validated the URL, so this cannot throw.
  if (new URL(rawUrl).pathname !== '/') {
    throw new Error('SVC_INTERNAL_URL must be an origin with no path component (origin only)');
  }
}

/**
 * Requires JWT_ACCESS_SECRET outside development. The gateway verifies svc-issued
 * access tokens locally with this HMAC key — it MUST equal svc's JWT_ACCESS_SECRET
 * (svc/src/auth/auth.module.ts → ACCESS_TOKEN_SECRET_INJECT). A missing/empty secret
 * must fail boot rather than silently rejecting every token. Local dev may run without
 * it (the gateway defaults to svc's 'dev-access-secret' dev value — see app.module.ts).
 *
 * In production-like envs (production OR staging) the gateway additionally enforces the
 * SAME secret-quality bar svc does — a known-bad-default blocklist (incl. 'dev-access-secret')
 * plus a 32-char minimum — so the two can never diverge on what counts as an acceptable
 * shared HMAC key. Defense-in-depth: svc already catches a weak shared secret, but the
 * gateway is the second verifier of the very same tokens and should not boot with a weak
 * verification key on its own (XC-jwt-cors-cookies-F4). The quality bar is gated on
 * isProductionLike() (NOT all-non-development) so test/CI runs may still use a short or
 * default secret, matching svc's gating exactly.
 *
 * R5 (shared-dto >=0.0.261): isProductionLike() is a fail-CLOSED allowlist — only a
 * normalized 'development'/'test' skips the bar. Unset, empty, and typo'd values now
 * enforce it, where they previously skipped it. `npm start` (the only entry point that
 * leaves NODE_ENV unset; start:dev sets development, jest sets test) already required
 * every other boot secret, so this only completes that posture.
 */
export function validateJwtAccessSecret(secret: string | undefined, nodeEnv = process.env.NODE_ENV): void {
  if (nodeEnv === 'development') return;
  if (!secret) throw new Error('JWT_ACCESS_SECRET is required outside development');
  if (!isProductionLike(nodeEnv)) return;
  if (KNOWN_BAD_JWT_LITERALS.has(secret)) {
    throw new Error('JWT_ACCESS_SECRET is an insecure default value. Set it to a strong random secret matching svc in production.');
  }
  if (secret.length < MIN_JWT_SECRET_LENGTH) {
    throw new Error(`JWT_ACCESS_SECRET must be at least ${MIN_JWT_SECRET_LENGTH} chars in production (got ${secret.length}).`);
  }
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
 * Runtime read of a numeric env var, using the SAME ''-means-default semantics
 * validateNumericEnv enforces at boot (SSE-BUG-002).
 *
 * The services previously re-parsed process.env with `Number(process.env.X ??
 * default)`, but `Number('') === 0`, so a set-but-empty env var (a common
 * k8s/compose manifest artifact, e.g. `SSE_PER_ORG_LIMIT=`) sailed through the
 * boot gate yet became 0 at runtime — silently disabling the SSE surface
 * (0-cap → 429 all, 0 idle → instant reap, 0ms heartbeat → busy loop). Routing
 * every runtime read through this helper keeps boot validation and runtime
 * parsing from diverging. A non-finite/non-positive value falls back to the
 * default defensively (boot validation has already thrown on such a value).
 */
export function parseNumericEnv(name: string, defaultVal: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return defaultVal;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : defaultVal;
}

/**
 * ssefanoutser-1-4: OPT-IN cross-check that the absolute per-session SSE cap does
 * not exceed the access-token TTL.
 *
 * SseFanoutService's `SSE_MAX_SESSION_MS` closes a stream (forcing the EventSource
 * to reconnect through the full auth + run-ownership guard with a fresh token) to
 * bound how long a revoked/expired principal can keep a live stream. That bound
 * only holds while the cap is <= the access-token TTL — but the gateway never reads
 * the TTL (`JWT_ACCESS_EXPIRES_IN` is svc's env; the gateway only VERIFIES tokens,
 * it never issues them), so the invariant cannot be enforced unconditionally.
 *
 * This makes it enforceable WHEN the operator opts in by supplying the access-token
 * TTL (in ms) via `ACCESS_TOKEN_TTL_MS`: a `SSE_MAX_SESSION_MS` that exceeds it
 * FAILS BOOT (fail-closed — matching every other guard in this file and svc's
 * "refuses to boot if CORS unset" precedent). When `ACCESS_TOKEN_TTL_MS` is absent
 * the cap is left unchanged — we cannot check a bound we are not given, and this must
 * NOT become a hard cross-service dependency. Both values reuse `validateNumericEnv`
 * so a malformed number fails boot with the same message shape as the sibling envs.
 * The residual (unenforced by default) is tracked in meta/review-roulette/findings.md.
 */
export function validateSessionCapWithinTokenTtl(maxSessionRaw: string | undefined, tokenTtlRaw: string | undefined): void {
  if (tokenTtlRaw === undefined || tokenTtlRaw === '') return; // opt-in: nothing supplied → nothing to check
  const tokenTtlMs = validateNumericEnv('ACCESS_TOKEN_TTL_MS', tokenTtlRaw, 0);
  const maxSessionMs = validateNumericEnv('SSE_MAX_SESSION_MS', maxSessionRaw, 15 * 60 * 1000);
  if (maxSessionMs > tokenTtlMs) {
    throw new Error(`SSE_MAX_SESSION_MS (${maxSessionMs}) must be <= ACCESS_TOKEN_TTL_MS (${tokenTtlMs}): a session cap larger than the access-token TTL lets a revoked/expired principal keep a live SSE stream past token expiry (ssefanoutser-1-4).`);
  }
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
