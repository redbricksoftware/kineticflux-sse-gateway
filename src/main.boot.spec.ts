import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken, validateNumericEnv, parseNumericEnv } from './bootValidation.js';

describe('validateSvcInternalUrl (HIGH-3)', () => {
  it('allows any value in development', () => {
    expect(() => validateSvcInternalUrl('http://localhost:3000', 'development')).not.toThrow();
  });
  it('rejects missing url in production', () => {
    expect(() => validateSvcInternalUrl(undefined, 'production')).toThrow(/required/i);
  });
  // assertPublicUrl deliberately collapses every rejection reason (disallowed
  // scheme, credentials, loopback, blocked IP) into one generic "host not allowed"
  // message so it can't be used as an SSRF oracle. We assert rejection + the
  // generic message, not a reason-specific one.
  it('rejects http scheme in production (only https allowed)', () => {
    expect(() => validateSvcInternalUrl('http://svc.internal:3000', 'production')).toThrow(/host not allowed/i);
  });
  it('rejects loopback host in production', () => {
    expect(() => validateSvcInternalUrl('https://localhost:3000', 'production')).toThrow(/host not allowed/i);
    expect(() => validateSvcInternalUrl('https://127.0.0.1:3000', 'production')).toThrow(/host not allowed/i);
  });
  it('allows an https internal/cluster host (incl. private IP) in production', () => {
    expect(() => validateSvcInternalUrl('https://svc.svc.cluster.local:3000', 'production')).not.toThrow();
  });
  it('rejects a path-bearing url in production (SSE-QUAL-004: origin only)', () => {
    expect(() => validateSvcInternalUrl('https://svc.svc.cluster.local:3000/api', 'production')).toThrow(/origin only|path/i);
  });
});

describe('validateJwtAccessSecret (SEC-1: aligns with svc JWT_ACCESS_SECRET)', () => {
  // A 32+ char strong secret used by the happy-path assertions below.
  const STRONG_SECRET = 'a'.repeat(48);

  it('allows a missing secret in development', () => {
    expect(() => validateJwtAccessSecret(undefined, 'development')).not.toThrow();
  });
  it('rejects a missing secret in production, naming JWT_ACCESS_SECRET', () => {
    expect(() => validateJwtAccessSecret(undefined, 'production')).toThrow(/JWT_ACCESS_SECRET/);
    expect(() => validateJwtAccessSecret('', 'production')).toThrow(/JWT_ACCESS_SECRET/);
  });
  it('allows a strong (32+ char) secret in production', () => {
    expect(() => validateJwtAccessSecret(STRONG_SECRET, 'production')).not.toThrow();
    expect(() => validateJwtAccessSecret(STRONG_SECRET, 'staging')).not.toThrow();
  });

  // XC-jwt-cors-cookies-F4: parity with svc's assertJwtSecret secret-quality bar.
  it('rejects a known-bad default literal in production-like envs', () => {
    expect(() => validateJwtAccessSecret('dev-access-secret', 'production')).toThrow(/insecure default/i);
    expect(() => validateJwtAccessSecret('changeme', 'staging')).toThrow(/insecure default/i);
  });
  it('rejects a too-short secret in production-like envs (<32 chars)', () => {
    expect(() => validateJwtAccessSecret('s3cret', 'production')).toThrow(/at least 32 chars/i);
    expect(() => validateJwtAccessSecret('a'.repeat(31), 'staging')).toThrow(/at least 32 chars/i);
  });
  it('only requires presence (not the quality bar) for non-production-like non-dev envs', () => {
    // e.g. NODE_ENV=test or undefined: presence is enforced, but the
    // known-bad/min-length bar is NOT — matching svc's isProductionLike gating.
    expect(() => validateJwtAccessSecret('dev-access-secret', 'test')).not.toThrow();
    expect(() => validateJwtAccessSecret('short', undefined)).not.toThrow();
    expect(() => validateJwtAccessSecret(undefined, 'test')).toThrow(/JWT_ACCESS_SECRET/);
  });
});

describe('validateSvcInternalToken (CRIT-G1: run-ownership check needs the internal token)', () => {
  it('allows a missing token in development', () => {
    expect(() => validateSvcInternalToken(undefined, 'development')).not.toThrow();
  });
  it('rejects a missing/blank token outside development', () => {
    expect(() => validateSvcInternalToken(undefined, 'production')).toThrow(/SVC_INTERNAL_TOKEN/);
    expect(() => validateSvcInternalToken('', 'production')).toThrow(/SVC_INTERNAL_TOKEN/);
    expect(() => validateSvcInternalToken('   ', 'production')).toThrow(/SVC_INTERNAL_TOKEN/);
  });
  it('allows a present token outside development', () => {
    expect(() => validateSvcInternalToken('an-internal-token', 'production')).not.toThrow();
  });
});

describe('validateNumericEnv (SSE-GW-11/SSE-GW-7: boot-time numeric env validation)', () => {
  it('returns the defaultVal when the env var is undefined', () => {
    expect(validateNumericEnv('X', undefined, 5)).toBe(5);
  });
  it('returns the defaultVal when the env var is empty string', () => {
    expect(validateNumericEnv('X', '', 5)).toBe(5);
  });
  it('returns the parsed number for a valid positive finite value', () => {
    expect(validateNumericEnv('X', '1000', 5)).toBe(1000);
  });
  it('throws for a non-numeric value (NaN guard)', () => {
    expect(() => validateNumericEnv('X', 'abc', 5)).toThrow(/X must be a positive finite number/);
  });
  it('throws for zero (non-positive guard)', () => {
    expect(() => validateNumericEnv('X', '0', 5)).toThrow(/X must be a positive finite number/);
  });
  it('throws for a negative value', () => {
    expect(() => validateNumericEnv('X', '-100', 5)).toThrow(/X must be a positive finite number/);
  });
  it('throws for Infinity', () => {
    expect(() => validateNumericEnv('X', 'Infinity', 5)).toThrow(/X must be a positive finite number/);
  });
});

// SSE-BUG-002: the services must consume the SAME ''-means-default semantics the
// boot gate uses. `Number('')` is 0, so a set-but-empty env var (a common k8s
// manifest artifact) previously sailed through validateNumericEnv at boot yet
// parsed to 0 at runtime — silently disabling the SSE surface (0-cap, instant
// reap, 0ms heartbeat). parseNumericEnv reads process.env with the boot gate's
// exact semantics so the two can never diverge.
describe('parseNumericEnv (SSE-BUG-002: runtime reads match the boot gate semantics)', () => {
  const KEY = 'SSE_TEST_NUMERIC_ENV';
  afterEach(() => {
    delete process.env[KEY];
  });

  it('returns the default when the env var is unset', () => {
    delete process.env[KEY];
    expect(parseNumericEnv(KEY, 50)).toBe(50);
  });

  it('returns the default when the env var is set but EMPTY (the Number("")===0 trap)', () => {
    process.env[KEY] = '';
    expect(parseNumericEnv(KEY, 50)).toBe(50);
  });

  it('returns the parsed value for a valid positive number', () => {
    process.env[KEY] = '15000';
    expect(parseNumericEnv(KEY, 50)).toBe(15000);
  });

  it('falls back to the default for a non-finite or non-positive value (defensive; boot already threw)', () => {
    process.env[KEY] = 'abc';
    expect(parseNumericEnv(KEY, 50)).toBe(50);
    process.env[KEY] = '0';
    expect(parseNumericEnv(KEY, 50)).toBe(50);
    process.env[KEY] = '-5';
    expect(parseNumericEnv(KEY, 50)).toBe(50);
  });
});

describe('requireCorsOrigins (HIGH-2)', () => {
  it('requires CORS_ALLOWED_ORIGINS outside development', () => {
    expect(() => requireCorsOrigins('', 'production')).toThrow(/CORS_ALLOWED_ORIGINS/);
  });
  it('parses a comma-separated allowlist in production', () => {
    expect(requireCorsOrigins('https://app.kineticflux.com', 'production')).toEqual(['https://app.kineticflux.com']);
  });
  it('returns empty list in development without throwing', () => {
    expect(requireCorsOrigins('', 'development')).toEqual([]);
  });
});
