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
});
