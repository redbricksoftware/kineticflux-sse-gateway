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
    expect(app.enableCors).toHaveBeenCalledWith({ origin: ['https://app.kineticflux.com'] });
  });

  it('reflects any origin (origin:true) only in development', () => {
    const app = stub();
    configureApp(app as unknown as INestApplication, { NODE_ENV: 'development' });
    expect(app.enableCors).toHaveBeenCalledWith({ origin: true });
  });

  it('throws (fails boot) when CORS_ALLOWED_ORIGINS is missing outside development', () => {
    const app = stub();
    expect(() => configureApp(app as unknown as INestApplication, { NODE_ENV: 'production' })).toThrow(/CORS_ALLOWED_ORIGINS/);
  });
});

describe('validateBootEnv (SSE-TEST-002: ordered validator sequence)', () => {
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

  // SSE-SEC-005: SVC_RUN_OWNER_CACHE_MAX_SIZE was read via parseNumericEnv at
  // runtime but was absent from the boot-validation list, so a typo'd value
  // silently fell back to the default instead of failing boot.
  it('throws on a bad SVC_RUN_OWNER_CACHE_MAX_SIZE even when the required vars are present (SSE-SEC-005)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SVC_RUN_OWNER_CACHE_MAX_SIZE: 'not-a-number',
      }),
    ).toThrow(/SVC_RUN_OWNER_CACHE_MAX_SIZE/);
  });

  // SSE-SEC-004 class-expansion: the missCounters hard cap gets the same
  // env-overridable, boot-validated treatment as the cache hard cap.
  it('throws on a bad SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE even when the required vars are present (SSE-SEC-004)', () => {
    expect(() =>
      validateBootEnv({
        NODE_ENV: 'production',
        SVC_INTERNAL_URL: 'https://svc.internal:3000',
        SVC_INTERNAL_TOKEN: 'tok',
        JWT_ACCESS_SECRET: 'a'.repeat(48),
        SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE: 'not-a-number',
      }),
    ).toThrow(/SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE/);
  });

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
});
