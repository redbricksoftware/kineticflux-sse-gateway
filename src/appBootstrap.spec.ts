import { jest } from '@jest/globals';
import type { INestApplication } from '@nestjs/common';
import { validateBootEnv, nestFactoryOptions, configureApp } from './appBootstrap.js';

// SSE-TEST-002: the boot wiring (validators, helmet, CORS allowlist,
// forceCloseConnections) carries the service's boot-time security + shutdown
// posture but had no regression net when inlined in bootstrap(). These lock it.

describe('nestFactoryOptions (SSE-PERF-003: graceful shutdown must not hang on SSE streams)', () => {
  it('enables forceCloseConnections so SIGTERM does not stall on never-ending SSE responses', () => {
    expect(nestFactoryOptions()).toMatchObject({ forceCloseConnections: true, bufferLogs: true });
  });
});

describe('configureApp (SSE-TEST-002: helmet + strict CORS allowlist)', () => {
  interface StubApp {
    use: jest.Mock;
    enableCors: jest.Mock;
  }
  function stub(): StubApp {
    return { use: jest.fn(), enableCors: jest.fn() };
  }

  it('applies helmet and a strict origin allowlist in production', () => {
    const app = stub();
    configureApp(app as unknown as INestApplication, { NODE_ENV: 'production', CORS_ALLOWED_ORIGINS: 'https://app.kineticflux.com' });
    expect(app.use).toHaveBeenCalledTimes(1); // helmet middleware
    expect(app.enableCors).toHaveBeenCalledWith({ origin: ['https://app.kineticflux.com'], exposedHeaders: ['Retry-After'] });
  });

  it('reflects any origin (origin:true) only in development', () => {
    const app = stub();
    configureApp(app as unknown as INestApplication, { NODE_ENV: 'development' });
    expect(app.enableCors).toHaveBeenCalledWith({ origin: true, exposedHeaders: ['Retry-After'] });
  });

  // bootvalidati-1-3: a mis-cased/padded dev NODE_ENV takes the SAME dev CORS path
  // (reflect + no CORS_ALLOWED_ORIGINS requirement) as 'development', via the shared
  // normalized isDevelopmentEnv check that requireCorsOrigins + isDev now both use.
  it('reflects any origin (origin:true) for a mis-cased/padded development env too', () => {
    const app = stub();
    configureApp(app as unknown as INestApplication, { NODE_ENV: ' Development ' });
    expect(app.enableCors).toHaveBeenCalledWith({ origin: true, exposedHeaders: ['Retry-After'] });
  });

  it('throws (fails boot) when CORS_ALLOWED_ORIGINS is missing outside development', () => {
    const app = stub();
    expect(() => configureApp(app as unknown as INestApplication, { NODE_ENV: 'production' })).toThrow(/CORS_ALLOWED_ORIGINS/);
  });
});

describe('validateBootEnv (SSE-TEST-002: ordered validator sequence)', () => {
  it.each([
    [{ NODE_ENV: 'development' }, 1],
    [{ NODE_ENV: 'development', JWT_ACCESS_SECRET: '' }, 1],
    [{ NODE_ENV: 'development', JWT_ACCESS_SECRET: 'same-as-svc' }, 0],
  ])('says so when it falls back to the development secret: %j', (env, warnings) => {
    const logger = { warn: jest.fn() };
    validateBootEnv(env, logger);
    expect(logger.warn).toHaveBeenCalledTimes(warnings);
  });

  it('throws when a required var is missing in production', () => {
    expect(() => validateBootEnv({ NODE_ENV: 'production' })).toThrow(/SVC_INTERNAL_URL/);
  });

  it('throws on a bad numeric tuning var even when the required vars are present', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SSE_PER_ORG_LIMIT: 'not-a-number',
      }),
    ).toThrow(/SSE_PER_ORG_LIMIT/);
  });

  it('passes for a complete, valid production env', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
      }),
    ).not.toThrow();
  });

  it('passes when only SSE_GATEWAY_INTERNAL_TOKEN is set without SVC_INTERNAL_TOKEN (High #5)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SSE_GATEWAY_INTERNAL_TOKEN: 'dedicated-tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
      }),
    ).not.toThrow();
  });

  // RW-POLISH-sse-3: SVC_RUN_OWNER_CACHE_MAX_SIZE / SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE
  // (formerly boot-validated here, SSE-SEC-005 / SSE-SEC-004) were hard caps on
  // the ownership cache's and miss-rate limiter's per-process in-memory Maps.
  // Both moved to Redis (runOwnership.service.ts) — Redis TTL governs key
  // lifetime natively, so these envs and their boot validation no longer apply.

  // Class-expansion: SSE_REDIS_COMMAND_TIMEOUT_MS (redisClients.provider.ts) was
  // the one other numeric tuning env using a silent-fallback `Number(...)` +
  // isFinite/positive check with no boot validation and no docs — same gap class
  // as SSE-SEC-005.
  it('throws on a bad SSE_REDIS_COMMAND_TIMEOUT_MS even when the required vars are present (class-expansion of SSE-SEC-005)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SSE_REDIS_COMMAND_TIMEOUT_MS: 'not-a-number',
      }),
    ).toThrow(/SSE_REDIS_COMMAND_TIMEOUT_MS/);
  });

  // RES-SSE-3: the cached-unavailability TTL gets the same boot-validated
  // treatment as its real-404 sibling (SVC_RUN_OWNER_NEG_CACHE_TTL_MS).
  it('throws on a bad SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS even when the required vars are present (RES-SSE-3)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS: 'not-a-number',
      }),
    ).toThrow(/SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS/);
  });

  // RES-SSE-4a: SHUTDOWN_DRAIN_MS bounds the SIGTERM drain wait.
  it('throws on a bad SHUTDOWN_DRAIN_MS even when the required vars are present (RES-SSE-4a)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SHUTDOWN_DRAIN_MS: 'not-a-number',
      }),
    ).toThrow(/SHUTDOWN_DRAIN_MS/);
  });

  // RES-SSE-4b: MAX_TOTAL_CONNECTIONS bounds the process-wide connection ceiling.
  it('throws on a bad MAX_TOTAL_CONNECTIONS even when the required vars are present (RES-SSE-4b)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        MAX_TOTAL_CONNECTIONS: 'not-a-number',
      }),
    ).toThrow(/MAX_TOTAL_CONNECTIONS/);
  });

  // RES-SSE-3: SVC_HEALTH_TIMEOUT_MS bounds /ready's svc-reachability probe
  // (health.controller.ts) — same treatment as every sibling tuning env.
  it('throws on a bad SVC_HEALTH_TIMEOUT_MS even when the required vars are present (RES-SSE-3)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SVC_HEALTH_TIMEOUT_MS: 'not-a-number',
      }),
    ).toThrow(/SVC_HEALTH_TIMEOUT_MS/);
  });

  // SSE-SEC-001 Part A: the absolute SSE session cap is a boot-validated numeric
  // tuning env like its siblings — a typo fails boot instead of silently falling
  // back to the default. (Its ≤-access-token-TTL invariant is a docs/ops concern.)
  it('throws on a bad SSE_MAX_SESSION_MS even when the required vars are present (SSE-SEC-001-A)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SSE_MAX_SESSION_MS: 'not-a-number',
      }),
    ).toThrow(/SSE_MAX_SESSION_MS/);
  });

  // SSE-BUG-002 part 2: the first-writer SUBSCRIBE deadline is boot-validated like its
  // siblings. A typo must fail boot rather than fall back to the default, because the
  // value is what bounds a wedged subscriber into the fail-fast.
  it('throws on a bad SSE_SUBSCRIBE_TIMEOUT_MS even when the required vars are present (SSE-BUG-002 part 2)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SSE_SUBSCRIBE_TIMEOUT_MS: 'not-a-number',
      }),
    ).toThrow(/SSE_SUBSCRIBE_TIMEOUT_MS/);
  });

  // ── session-cap ≤ access-token-TTL cross-check (ssefanoutser-1-4 + ssefanoutser-1-2) ──
  // The absolute per-session cap (SSE_MAX_SESSION_MS) MUST be ≤ the access-token TTL for
  // the re-auth guarantee to hold, but the gateway never reads the TTL (JWT_ACCESS_EXPIRES_IN
  // is svc's env). When ACCESS_TOKEN_TTL_MS is supplied, the cap exceeding it fails boot.
  // ssefanoutser-1-2 closes the unset-TTL hole: in a DEPLOYED env (prodBase below), a cap
  // RAISED beyond the shipped default with no TTL now fails boot too (fail-safe) instead of
  // silently booting green; the aligned default (or any lower cap) still boots clean.
  const prodBase = {
    NODE_ENV: 'production',
    SVC_INTERNAL_URL: 'https://svc.internal:3000',
    SVC_INTERNAL_TOKEN: 'tok',
    JWT_ACCESS_SECRET: 'a'.repeat(48),
  };

  it('fails boot when ACCESS_TOKEN_TTL_MS is set and SSE_MAX_SESSION_MS exceeds it (ssefanoutser-1-4)', () => {
    expect(() =>
      validateBootEnv({
        ...prodBase,
        SSE_MAX_SESSION_MS: '900000', // 15 min
        ACCESS_TOKEN_TTL_MS: '600000', // 10 min — cap must not exceed this
      }),
    ).toThrow(/SSE_MAX_SESSION_MS.*ACCESS_TOKEN_TTL_MS|ACCESS_TOKEN_TTL_MS/);
  });

  it('fails boot when the DEFAULT SSE_MAX_SESSION_MS (15m) exceeds a supplied ACCESS_TOKEN_TTL_MS (ssefanoutser-1-4)', () => {
    // SSE_MAX_SESSION_MS unset → default 15*60*1000 = 900000, which exceeds a 10-min TTL.
    expect(() => validateBootEnv({ ...prodBase, ACCESS_TOKEN_TTL_MS: '600000' })).toThrow(/SSE_MAX_SESSION_MS/);
  });

  it('fails boot in a deployed env when ACCESS_TOKEN_TTL_MS is absent and SSE_MAX_SESSION_MS is RAISED beyond the default (ssefanoutser-1-2)', () => {
    // production (deployed) + cap raised to 1h with no TTL → the cap-≤-TTL invariant cannot
    // be verified, so it fails boot fail-safe instead of the old silent green.
    expect(() => validateBootEnv({ ...prodBase, SSE_MAX_SESSION_MS: '3600000' })).toThrow(/SSE_MAX_SESSION_MS/);
  });

  it('boots when ACCESS_TOKEN_TTL_MS is absent and SSE_MAX_SESSION_MS is the aligned default (no cross-service dependency)', () => {
    // The shipped default (unset) is within the verifiable bound → zero-config boot, no TTL needed.
    expect(() => validateBootEnv({ ...prodBase })).not.toThrow();
  });

  it('boots when ACCESS_TOKEN_TTL_MS is absent and SSE_MAX_SESSION_MS is set BELOW the default (strictly safer)', () => {
    // A lower cap can only ever be ≤ the TTL the default already satisfies → boots clean.
    expect(() => validateBootEnv({ ...prodBase, SSE_MAX_SESSION_MS: '600000' })).not.toThrow();
  });

  it('boots when ACCESS_TOKEN_TTL_MS is set and SSE_MAX_SESSION_MS is within it (present-and-satisfied)', () => {
    expect(() =>
      validateBootEnv({
        ...prodBase,
        SSE_MAX_SESSION_MS: '600000', // 10 min
        ACCESS_TOKEN_TTL_MS: '900000', // 15 min — cap is safely under
      }),
    ).not.toThrow();
  });

  it('boots when SSE_MAX_SESSION_MS exactly equals ACCESS_TOKEN_TTL_MS (≤ boundary is inclusive)', () => {
    expect(() =>
      validateBootEnv({
        ...prodBase,
        SSE_MAX_SESSION_MS: '600000',
        ACCESS_TOKEN_TTL_MS: '600000',
      }),
    ).not.toThrow();
  });

  it('fails boot on a malformed ACCESS_TOKEN_TTL_MS (validated like the sibling numeric envs)', () => {
    expect(() => validateBootEnv({ ...prodBase, ACCESS_TOKEN_TTL_MS: 'not-a-number' })).toThrow(/ACCESS_TOKEN_TTL_MS/);
  });
});
