import { isProductionLike } from '@kineticflux/shared-dto/env/isProductionLike';
import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken, validateNumericEnv, parseNumericEnv, validateSessionCapWithinTokenTtl, isDevelopmentEnv, DEFAULT_MAX_SESSION_MS } from './bootValidation.js';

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
  describe('with INTERNAL_HTTP_HOSTS', () => {
    const before = process.env.INTERNAL_HTTP_HOSTS;
    afterEach(() => {
      if (before === undefined) delete process.env.INTERNAL_HTTP_HOSTS;
      else process.env.INTERNAL_HTTP_HOSTS = before;
    });

    it('allows http to the named container, and to no other host', () => {
      process.env.INTERNAL_HTTP_HOSTS = 'svc';
      expect(() => validateSvcInternalUrl('http://svc:3000', 'production')).not.toThrow();
      expect(() => validateSvcInternalUrl('http://svc.internal:3000', 'production')).toThrow(/host not allowed/i);
      expect(() => validateSvcInternalUrl('http://svc:3000/path', 'production')).toThrow(/origin only/i);
    });

    it.each(['svc.example.com', '10.0.0.1', '2130706433', 'localhost', 'http://svc'])('refuses to start with %s in the list', (name) => {
      process.env.INTERNAL_HTTP_HOSTS = name;
      expect(() => validateSvcInternalUrl('http://svc:3000', 'production')).toThrow(/names of containers/);
    });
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
  // bootvalidati-1-1: origin-only must also reject a query or fragment — their
  // pathname is still '/', so a pathname-only check let them boot green.
  it('rejects a query-bearing url in production (bootvalidati-1-1: origin only, no query)', () => {
    expect(() => validateSvcInternalUrl('https://svc.svc.cluster.local:3000/?x=1', 'production')).toThrow(/origin only|query|path/i);
  });
  it('rejects a fragment-bearing url in production (bootvalidati-1-1: origin only, no fragment)', () => {
    expect(() => validateSvcInternalUrl('https://svc.svc.cluster.local:3000/#frag', 'production')).toThrow(/origin only|fragment|path/i);
  });
  it('still allows a bare origin (no path/query/fragment) in production (bootvalidati-1-1 negative control)', () => {
    expect(() => validateSvcInternalUrl('https://svc.svc.cluster.local:3000', 'production')).not.toThrow();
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
  it('only requires presence (not the quality bar) for an explicit test env', () => {
    // NODE_ENV=test is on isProductionLike's allowlist of recognized non-production
    // envs: presence is enforced, but the known-bad/min-length bar is NOT — matching
    // svc's isProductionLike gating. Passing `undefined` here does NOT exercise an
    // unset env: both this function and isProductionLike default the parameter to
    // process.env.NODE_ENV, which jest sets to 'test'. See the fail-closed case below.
    expect(() => validateJwtAccessSecret('dev-access-secret', 'test')).not.toThrow();
    expect(() => validateJwtAccessSecret('short', undefined)).not.toThrow();
    expect(() => validateJwtAccessSecret(undefined, 'test')).toThrow(/JWT_ACCESS_SECRET/);
  });

  // R5 (shared-dto >=0.0.261): isProductionLike is an ALLOWLIST — only a normalized
  // 'development'/'test' is non-production. Unset, empty, and every typo now enforce
  // the quality bar instead of skipping it, so an env-var mistake can only ever ADD
  // the check. Pins that direction at the gateway's one call site.
  it('enforces the quality bar for an unset/empty/typo NODE_ENV (fail-closed)', () => {
    expect(() => validateJwtAccessSecret('short', '')).toThrow(/at least 32 chars/i);
    expect(() => validateJwtAccessSecret('dev-access-secret', 'prodution')).toThrow(/insecure default/i);
    expect(() => validateJwtAccessSecret('dev-access-secret', 'dev')).toThrow(/insecure default/i);

    // A genuinely absent NODE_ENV — the default parameter re-reads process.env, so
    // the variable must actually be deleted rather than passed as undefined.
    const saved = process.env.NODE_ENV;
    try {
      delete process.env.NODE_ENV;
      expect(() => validateJwtAccessSecret('short')).toThrow(/at least 32 chars/i);
    } finally {
      // Assigning undefined to process.env stringifies it to 'undefined'; re-delete instead.
      if (saved === undefined) delete process.env.NODE_ENV;
      else process.env.NODE_ENV = saved;
    }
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

// ── validateSessionCapWithinTokenTtl (ssefanoutser-1-4 + ssefanoutser-1-2) ──────
// The absolute per-session cap (SSE_MAX_SESSION_MS) MUST be ≤ the access-token TTL for
// the re-auth guarantee to hold. The gateway can only VERIFY this when the operator
// supplies ACCESS_TOKEN_TTL_MS. ssefanoutser-1-2 closes the unset-TTL hole: a cap raised
// beyond the shipped default with no TTL fails boot in a deployed env (fail-safe) and
// WARNs in an explicit dev/test env — the aligned default (or any lower cap) boots clean.
describe('validateSessionCapWithinTokenTtl (session cap ≤ access-token TTL)', () => {
  const DEFAULT_MS = 15 * 60 * 1000; // shipped SSE_MAX_SESSION_MS default (aligned to the ~15-min token TTL)

  // Case 1: TTL supplied → verify the exact bound (ssefanoutser-1-4, unchanged).
  it('throws when the cap exceeds a supplied ACCESS_TOKEN_TTL_MS', () => {
    expect(() => validateSessionCapWithinTokenTtl('900000', '600000', 'production')).toThrow(/SSE_MAX_SESSION_MS.*ACCESS_TOKEN_TTL_MS/);
  });
  it('passes when the cap is ≤ a supplied TTL (boundary inclusive), regardless of env', () => {
    expect(() => validateSessionCapWithinTokenTtl('600000', '600000', 'production')).not.toThrow();
    expect(() => validateSessionCapWithinTokenTtl('600000', '900000', 'development')).not.toThrow();
  });

  // Case 2: no TTL, cap within the shipped-default verifiable bound → boots clean.
  it('boots clean when no TTL is supplied and the cap is the aligned default (deployed)', () => {
    expect(() => validateSessionCapWithinTokenTtl(undefined, undefined, 'production')).not.toThrow();
  });
  it('boots clean (no warn) when no TTL is supplied and the cap is BELOW the default (deployed)', () => {
    const warn = jest.fn<void, [message: string, context?: Record<string, unknown>]>();
    expect(() => validateSessionCapWithinTokenTtl(String(DEFAULT_MS - 1), undefined, 'production', { warn })).not.toThrow();
    expect(warn).not.toHaveBeenCalled();
  });

  // Case 3: no TTL, cap RAISED beyond the default → fail-safe (ssefanoutser-1-2).
  it('THROWS in a deployed env when the cap is raised beyond the default with no TTL', () => {
    expect(() => validateSessionCapWithinTokenTtl(String(DEFAULT_MS + 1), undefined, 'production')).toThrow(/cannot be verified.*ssefanoutser-1-2/s);
  });
  it('THROWS for an unset/typo NODE_ENV too (isProductionLike fail-closed allowlist)', () => {
    expect(() => validateSessionCapWithinTokenTtl('3600000', undefined, '')).toThrow(/ssefanoutser-1-2/);
    expect(() => validateSessionCapWithinTokenTtl('3600000', undefined, 'staign')).toThrow(/ssefanoutser-1-2/);
  });
  it('WARNS (does not throw) in an explicit dev/test env when the cap is raised beyond the default with no TTL', () => {
    const warn = jest.fn<void, [message: string, context?: Record<string, unknown>]>();
    expect(() => validateSessionCapWithinTokenTtl('3600000', undefined, 'development', { warn })).not.toThrow();
    expect(warn).toHaveBeenCalledTimes(1);
    const call = warn.mock.calls[0];
    expect(call[0]).toMatch(/cannot be verified.*ssefanoutser-1-2/s);
    expect(call[1]).toMatchObject({ SSE_MAX_SESSION_MS: 3600000 });
  });
  it('WARNS for an explicit test env as well (jest ambient), not just development', () => {
    const warn = jest.fn<void, [message: string, context?: Record<string, unknown>]>();
    expect(() => validateSessionCapWithinTokenTtl('3600000', undefined, 'test', { warn })).not.toThrow();
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it('fails boot on a malformed number like the sibling numeric envs', () => {
    expect(() => validateSessionCapWithinTokenTtl('not-a-number', undefined, 'development')).toThrow(/SSE_MAX_SESSION_MS/);
    expect(() => validateSessionCapWithinTokenTtl('900000', 'not-a-number', 'production')).toThrow(/ACCESS_TOKEN_TTL_MS/);
  });
});

// ── DEFAULT_MAX_SESSION_MS (bootvalidati-1-2: one source of truth for the 15-min cap) ──
// The 15-min default was copied at three sites (the runtime cap in SseFanoutService,
// the boot numeric-env default in appBootstrap, and the TTL cross-check here). The boot
// cross-check only stayed accurate while its copy equalled the runtime cap's copy. One
// exported constant now feeds all three, tying the boot invariant to the value it protects.
describe('DEFAULT_MAX_SESSION_MS (bootvalidati-1-2: single source for the shipped 15-min SSE cap)', () => {
  it('is the shipped 15-minute default', () => {
    expect(DEFAULT_MAX_SESSION_MS).toBe(15 * 60 * 1000);
  });

  it('is the effective cap the boot TTL cross-check compares against when SSE_MAX_SESSION_MS is unset', () => {
    // A TTL one ms UNDER the shared default must fail boot — proving the cross-check's
    // default cap is DEFAULT_MAX_SESSION_MS itself (so the constant flows into the invariant).
    expect(() => validateSessionCapWithinTokenTtl(undefined, String(DEFAULT_MAX_SESSION_MS - 1), 'production')).toThrow(/SSE_MAX_SESSION_MS.*ACCESS_TOKEN_TTL_MS/);
    // A TTL exactly EQUAL to the shared default is within the (inclusive) bound → boots.
    expect(() => validateSessionCapWithinTokenTtl(undefined, String(DEFAULT_MAX_SESSION_MS), 'production')).not.toThrow();
  });
});

// ── isDevelopmentEnv normalized dev gate (bootvalidati-1-3) ─────────────────────────
// The dev-bypass gates used a raw `=== 'development'`, so a mis-cased or padded local
// NODE_ENV ('Development', ' development ') skipped the bypass and demanded the full
// production posture at a local boot. isDevelopmentEnv normalizes the same way
// isProductionLike does (trim + lowercase), and the two never contradict.
describe('isDevelopmentEnv (bootvalidati-1-3: normalized dev-env check)', () => {
  it('detects development regardless of case or surrounding whitespace', () => {
    expect(isDevelopmentEnv('development')).toBe(true);
    expect(isDevelopmentEnv('Development')).toBe(true);
    expect(isDevelopmentEnv(' development ')).toBe(true);
    expect(isDevelopmentEnv('DEVELOPMENT')).toBe(true);
  });

  it('is false for unset/empty/test/staging/production/typo (fail-safe → prod checks enforced)', () => {
    expect(isDevelopmentEnv(undefined)).toBe(false);
    expect(isDevelopmentEnv('')).toBe(false);
    expect(isDevelopmentEnv('test')).toBe(false);
    expect(isDevelopmentEnv('staging')).toBe(false);
    expect(isDevelopmentEnv('production')).toBe(false);
    expect(isDevelopmentEnv('developmnt')).toBe(false); // typo
  });

  // Consistency guard: a value must never be BOTH dev-bypass here AND production-like
  // in isProductionLike — otherwise the two would send the same NODE_ENV down
  // contradictory security paths.
  it('never contradicts isProductionLike', () => {
    for (const v of ['development', 'Development', ' development ', 'DEVELOPMENT', 'test', 'staging', 'production', '', 'typo', undefined]) {
      expect(isDevelopmentEnv(v) && isProductionLike(v)).toBe(false);
    }
  });

  // Each dev-bypass gate now honors the normalized check: mis-cased dev bypasses.
  it('validateSvcInternalUrl bypasses for a mis-cased/padded development env', () => {
    expect(() => validateSvcInternalUrl(undefined, 'Development')).not.toThrow();
    expect(() => validateSvcInternalUrl(undefined, ' development ')).not.toThrow();
  });
  it('validateJwtAccessSecret bypasses (no secret required) for a mis-cased development env', () => {
    expect(() => validateJwtAccessSecret(undefined, 'Development')).not.toThrow();
  });
  it('validateSvcInternalToken bypasses for a mis-cased development env', () => {
    expect(() => validateSvcInternalToken(undefined, ' DEVELOPMENT ')).not.toThrow();
  });
  it('requireCorsOrigins bypasses (no throw, empty list) for a mis-cased development env', () => {
    expect(requireCorsOrigins('', 'Development')).toEqual([]);
  });

  // Fail-safe direction preserved: anything NOT normalized-'development' still enforces
  // the production checks — production, staging, a typo, and unset alike.
  it('still enforces the production checks for production/staging/typo/unset', () => {
    expect(() => validateSvcInternalUrl(undefined, 'production')).toThrow(/required/i);
    expect(() => validateSvcInternalUrl(undefined, 'Producton')).toThrow(/required/i); // typo enforces
    expect(() => validateJwtAccessSecret(undefined, 'staging')).toThrow(/JWT_ACCESS_SECRET/);
    expect(() => validateSvcInternalToken(undefined, 'prod')).toThrow(/SVC_INTERNAL_TOKEN/);
    expect(() => requireCorsOrigins('', 'staging')).toThrow(/CORS_ALLOWED_ORIGINS/);
  });
});
