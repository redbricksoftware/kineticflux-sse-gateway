import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken, validateNumericEnv } from './bootValidation.js';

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
});

describe('validateJwtAccessSecret (SEC-1: aligns with svc JWT_ACCESS_SECRET)', () => {
  it('allows a missing secret in development', () => {
    expect(() => validateJwtAccessSecret(undefined, 'development')).not.toThrow();
  });
  it('rejects a missing secret in production, naming JWT_ACCESS_SECRET', () => {
    expect(() => validateJwtAccessSecret(undefined, 'production')).toThrow(/JWT_ACCESS_SECRET/);
    expect(() => validateJwtAccessSecret('', 'production')).toThrow(/JWT_ACCESS_SECRET/);
  });
  it('allows a present secret in production', () => {
    expect(() => validateJwtAccessSecret('s3cret', 'production')).not.toThrow();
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
