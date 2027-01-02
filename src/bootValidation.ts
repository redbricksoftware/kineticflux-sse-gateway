import { assertPublicUrlSync } from '@kineticflux/shared-dto/network';
import { isProductionLike } from '@kineticflux/shared-dto/env/isProductionLike';
import { KFLogger } from '@kineticflux/logger';
import { SERVICE_NAME } from './constants.js';
import { internalHttpHosts } from './internalHttpHosts.js';

/**
 * Minimal boot-time warn sink. The boot-env validators run BEFORE the Nest DI graph
 * exists (main.ts calls validateBootEnv() first), so the one path that WARNs rather
 * than throws is handed a logger explicitly (or lazily builds a standalone KFLogger).
 * Kept structural so a test can inject a mock and assert the warning was emitted.
 */
export interface BootWarnLogger {
  warn(message: string, context?: Record<string, unknown>): void;
}

/**
 * The ONE shipped default for SSE_MAX_SESSION_MS — imported by every site that needs
 * it so the boot invariant stays tied to the exact value it protects (bootvalidati-1-2):
 *   - SseFanoutService.maxSessionMs — the ACTUAL runtime cap.
 *   - validateBootEnv's SSE_MAX_SESSION_MS numeric-env default (appBootstrap.ts).
 *   - validateSessionCapWithinTokenTtl below — the cross-check's effective cap when no
 *     SSE_MAX_SESSION_MS is set.
 * Previously this literal was copied at all three sites, so the TTL cross-check only
 * stayed accurate while its copy happened to equal the runtime cap's copy.
 *
 * It is the one value known to align with the ~15-min access-token TTL, so it also
 * doubles as the "verifiable bound" the session-cap check compares against when no
 * ACCESS_TOKEN_TTL_MS is supplied.
 */
export const DEFAULT_MAX_SESSION_MS = 15 * 60 * 1000;

/**
 * Normalized "is this an explicit development env?" check (bootvalidati-1-3).
 *
 * The dev-bypass gates below (SVC_INTERNAL_URL / JWT_ACCESS_SECRET / SVC_INTERNAL_TOKEN
 * / CORS_ALLOWED_ORIGINS) must treat a mis-cased or padded local `NODE_ENV`
 * ('Development', ' development ') the same as 'development', matching how shared-dto's
 * isProductionLike() normalizes (`.trim().toLowerCase()`). A raw `=== 'development'`
 * made those values skip the bypass and demand the full production posture at a local
 * boot (e.g. an HTTPS SVC_INTERNAL_URL).
 *
 * Fail-SAFE and consistent with isProductionLike: ONLY a value normalizing to exactly
 * 'development' bypasses; everything else (unset, empty, 'test', 'staging',
 * 'production', any typo) returns false → the prod checks stay enforced. Because
 * isProductionLike's allowlist is {development, test}, no value is ever both
 * dev-bypass here AND production-like there.
 */
export function isDevelopmentEnv(nodeEnv: string | undefined): boolean {
  return nodeEnv?.trim().toLowerCase() === 'development';
}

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
 * so RFC-1918 hostnames pass). Local dev keeps `http://localhost`. Plain http is only for a
 * container that INTERNAL_HTTP_HOSTS names.
 *
 * SSE-QUAL-004: also enforce the path-less (origin-only) constraint at boot.
 * RunOwnershipService.getRunOrg fails closed on any SVC_INTERNAL_URL that carries a
 * path, query, or fragment (all discarded when the ownership path is joined onto the
 * origin), so such a value would otherwise boot green and then 403 every single
 * subscription. Fail loudly at boot like every other misconfig instead; the
 * request-time check stays as defense-in-depth.
 */
export function validateSvcInternalUrl(rawUrl: string | undefined, nodeEnv = process.env.NODE_ENV): void {
  if (isDevelopmentEnv(nodeEnv)) return; // local dev keeps http://localhost
  if (!rawUrl) throw new Error('SVC_INTERNAL_URL is required outside development');
  const isNamedContainer = URL.canParse(rawUrl) && internalHttpHosts().has(new URL(rawUrl).hostname);
  assertPublicUrlSync(rawUrl, 'SVC_INTERNAL_URL', { allowedSchemes: new Set(isNamedContainer ? ['http:', 'https:'] : ['https:']) });
  // assertPublicUrlSync already parsed+validated the URL, so this cannot throw.
  // Origin-only means no path AND no query/fragment: `…/?x=1` and `…/#frag` keep
  // pathname === '/', so checking pathname alone let them boot green despite the
  // "origin only" contract (bootvalidati-1-1). Reject a non-empty search or hash too.
  const parsed = new URL(rawUrl);
  if (parsed.pathname !== '/' || parsed.search !== '' || parsed.hash !== '') {
    throw new Error('SVC_INTERNAL_URL must be an origin only, with no path, query, or fragment');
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
  if (isDevelopmentEnv(nodeEnv)) return;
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
  if (isDevelopmentEnv(nodeEnv)) return;
  if (!token || token.trim().length === 0) {
    throw new Error('SSE_GATEWAY_INTERNAL_TOKEN (or legacy SVC_INTERNAL_TOKEN) is required outside development (run-ownership check)');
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
 * Cross-check that the absolute per-session SSE cap (SSE_MAX_SESSION_MS) does not
 * exceed the access-token TTL.
 *
 * SseFanoutService's `SSE_MAX_SESSION_MS` closes a stream (forcing the EventSource
 * to reconnect through the full auth + run-ownership guard with a fresh token) to
 * bound how long a revoked/expired principal can keep a live stream. That bound
 * only holds while the cap is <= the access-token TTL — but the gateway never reads
 * the TTL (`JWT_ACCESS_EXPIRES_IN` is svc's env; the gateway only VERIFIES tokens,
 * it never issues them), so the exact invariant cannot be enforced unconditionally.
 *
 * THREE cases:
 *  1. ACCESS_TOKEN_TTL_MS supplied → verify the EXACT invariant: a cap that exceeds
 *     it FAILS BOOT (fail-closed, matching every other guard here — ssefanoutser-1-4).
 *  2. ACCESS_TOKEN_TTL_MS absent AND the cap is at/below the shipped default
 *     (DEFAULT_MAX_SESSION_MS, known to align to the ~15-min access-token TTL) →
 *     within the verifiable bound → boot clean. This keeps the aligned default (and
 *     any LOWER, strictly-safer cap) a zero-config, no-cross-service-dependency path.
 *  3. ACCESS_TOKEN_TTL_MS absent AND the cap is RAISED beyond the default → the
 *     cap-<=-TTL invariant CANNOT be verified. This is an auth-staleness control, so
 *     fail-safe (2026-08-14-ssefanoutser-1-2): in a DEPLOYED env (isProductionLike —
 *     production/staging, and, fail-closed, unset/typo NODE_ENV) FAIL BOOT; in an
 *     explicit development/test env WARN loudly and continue (so local dev, which
 *     ships NODE_ENV=development and never sets the svc-side TTL, is never blocked).
 *
 * Previously case 3 silently early-returned, so raising the cap without setting the
 * TTL booted green with the invariant unenforced — the hole this closes. The gateway
 * still takes on NO hard cross-service dependency: leaving SSE_MAX_SESSION_MS at (or
 * below) its default needs no ACCESS_TOKEN_TTL_MS anywhere; only RAISING it beyond the
 * known-safe default in a deployed env now requires proving it stays within the TTL.
 * Both numeric values reuse `validateNumericEnv` so a malformed number fails boot with
 * the same message shape as the sibling envs.
 */
export function validateSessionCapWithinTokenTtl(maxSessionRaw: string | undefined, tokenTtlRaw: string | undefined, nodeEnv: string | undefined = process.env.NODE_ENV, logger?: BootWarnLogger): void {
  const maxSessionMs = validateNumericEnv('SSE_MAX_SESSION_MS', maxSessionRaw, DEFAULT_MAX_SESSION_MS);

  // Case 1: operator supplied the TTL → verify the exact bound.
  if (tokenTtlRaw !== undefined && tokenTtlRaw !== '') {
    const tokenTtlMs = validateNumericEnv('ACCESS_TOKEN_TTL_MS', tokenTtlRaw, 0);
    if (maxSessionMs > tokenTtlMs) {
      throw new Error(`SSE_MAX_SESSION_MS (${maxSessionMs}) must be <= ACCESS_TOKEN_TTL_MS (${tokenTtlMs}): a session cap larger than the access-token TTL lets a revoked/expired principal keep a live SSE stream past token expiry (ssefanoutser-1-4).`);
    }
    return;
  }

  // Case 2: no TTL, cap within the shipped-default verifiable bound → nothing to flag.
  if (maxSessionMs <= DEFAULT_MAX_SESSION_MS) return;

  // Case 3: no TTL, cap raised beyond the verifiable bound → cannot confirm cap <= TTL.
  const message = `SSE_MAX_SESSION_MS (${maxSessionMs}) is raised above the shipped default (${DEFAULT_MAX_SESSION_MS}) but ACCESS_TOKEN_TTL_MS is unset, so the cap-<=-access-token-TTL invariant cannot be verified. A cap larger than the access-token TTL lets a revoked/expired principal keep a live SSE stream past token expiry. Set ACCESS_TOKEN_TTL_MS to svc's access-token TTL (ms) to enable the check (ssefanoutser-1-2).`;
  if (isProductionLike(nodeEnv)) {
    throw new Error(message);
  }
  // Explicit development/test only: warn loudly, do not block local dev.
  (logger ?? new KFLogger({ service: SERVICE_NAME })).warn(message, {
    SSE_MAX_SESSION_MS: maxSessionMs,
    defaultMaxSessionMs: DEFAULT_MAX_SESSION_MS,
  });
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
  if (!isDevelopmentEnv(nodeEnv) && origins.length === 0) {
    throw new Error('CORS_ALLOWED_ORIGINS must be set outside development');
  }
  return origins;
}
