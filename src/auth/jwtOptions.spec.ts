import { buildJwtModuleOptions } from './jwtOptions.js';

// SSE-TEST-001: the JwtModule options carry the gateway's token-verification
// security posture (HS256 pin + dev-secret fallback). Inlined in app.module they
// had no coverage; extracting the factory makes them directly assertable so a
// regression (dropped algorithm pin, broken dev fallback) fails a test.
describe('buildJwtModuleOptions (SSE-TEST-001)', () => {
  it('treats an empty secret as not set', () => {
    expect(buildJwtModuleOptions('development', '').secret).toBe('dev-access-secret');
    expect(buildJwtModuleOptions('production', '').secret).toBeUndefined();
  });

  it('pins the verify algorithm to HS256 only', () => {
    expect(buildJwtModuleOptions('production', 'a'.repeat(48)).verifyOptions).toEqual({ algorithms: ['HS256'] });
  });

  it('uses the provided JWT_ACCESS_SECRET when set (any env)', () => {
    expect(buildJwtModuleOptions('production', 'strong-secret')).toMatchObject({ secret: 'strong-secret' });
    expect(buildJwtModuleOptions('development', 'strong-secret')).toMatchObject({ secret: 'strong-secret' });
  });

  it('falls back to the dev secret ONLY in development', () => {
    expect(buildJwtModuleOptions('development', undefined)).toMatchObject({ secret: 'dev-access-secret' });
  });

  // bootvalidati-1-3: the dev-secret fallback uses the normalized isDevelopmentEnv, so a
  // mis-cased/padded local NODE_ENV — which validateJwtAccessSecret also bypasses — takes
  // the dev fallback here too, instead of leaving the module with `secret: undefined`
  // (which would fail every token verification at a mis-cased local boot).
  it('falls back to the dev secret for a mis-cased/padded development env too', () => {
    expect(buildJwtModuleOptions('Development', undefined)).toMatchObject({ secret: 'dev-access-secret' });
    expect(buildJwtModuleOptions(' development ', undefined)).toMatchObject({ secret: 'dev-access-secret' });
  });

  it('leaves the secret undefined outside development when JWT_ACCESS_SECRET is unset', () => {
    // prod/staging never fall back to the well-known dev literal — boot validation
    // (validateJwtAccessSecret) has already thrown before this is reached.
    expect(buildJwtModuleOptions('production', undefined).secret).toBeUndefined();
    expect(buildJwtModuleOptions('staging', undefined).secret).toBeUndefined();
    expect(buildJwtModuleOptions(undefined, undefined).secret).toBeUndefined();
  });
});
