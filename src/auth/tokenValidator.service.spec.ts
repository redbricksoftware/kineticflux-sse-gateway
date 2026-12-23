import { JwtService } from '@nestjs/jwt';
import { UnauthorizedException } from '@nestjs/common';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { TokenValidatorService } from './tokenValidator.service.js';
import { buildJwtModuleOptions } from './jwtOptions.js';

const SECRET = 'test-secret';

describe('TokenValidatorService (local JWT verify, MEDIUM-3)', () => {
  const jwt = new JwtService({ secret: SECRET });
  const service = new TokenValidatorService(jwt);

  const sign = (payload: object) => jwt.signAsync(payload, { secret: SECRET, expiresIn: '15m' });

  it('verifies locally and returns userId + full per-scope permission entries, including the platform (null-org) bucket (SSE-ARCH-001)', async () => {
    const token = await sign({
      sub: 'user-1',
      userPermissions: [
        { organizationId: 'org-1', permissions: [PermissionENUM.FLOW_READ] },
        { organizationId: 'org-2', permissions: [] },
        { organizationId: null, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] }, // platform bucket — preserved, not filtered out
      ],
    });

    await expect(service.validate(`Bearer ${token}`)).resolves.toEqual({
      userId: 'user-1',
      expiresAtMs: expect.any(Number) as number,
      userPermissions: [
        { organizationId: 'org-1', permissions: [PermissionENUM.FLOW_READ] },
        { organizationId: 'org-2', permissions: [] },
        { organizationId: null, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] },
      ],
    });
  });

  it('says when the token expires, and refuses one that never does (sse-gateway-001-01)', async () => {
    const exp = Math.floor(Date.now() / 1000) + 60;
    const token = await jwt.signAsync({ sub: 'user-1', exp }, { secret: SECRET });
    await expect(service.validate(`Bearer ${token}`)).resolves.toMatchObject({ expiresAtMs: exp * 1000 });

    const forever = await jwt.signAsync({ sub: 'user-1' }, { secret: SECRET });
    await expect(service.validate(`Bearer ${forever}`)).rejects.toBeInstanceOf(UnauthorizedException);
  });

  it('defaults a missing/malformed permissions array on an entry to empty rather than dropping the entry', async () => {
    const token = await sign({ sub: 'user-1', userPermissions: [{ organizationId: 'org-1' }] });
    await expect(service.validate(`Bearer ${token}`)).resolves.toEqual({
      userId: 'user-1',
      expiresAtMs: expect.any(Number) as number,
      userPermissions: [{ organizationId: 'org-1', permissions: [] }],
    });
  });

  it('returns empty userPermissions when the token carries no scopes', async () => {
    const token = await sign({ sub: 'user-1', userPermissions: [] });
    await expect(service.validate(`Bearer ${token}`)).resolves.toEqual({
      userId: 'user-1',
      expiresAtMs: expect.any(Number) as number,
      userPermissions: [],
    });
  });

  it('rejects a token signed with a different secret', async () => {
    const other = new JwtService({ secret: 'other-secret' });
    const token = await other.signAsync({ sub: 'user-1' }, { secret: 'other-secret' });
    await expect(service.validate(`Bearer ${token}`)).rejects.toBeInstanceOf(UnauthorizedException);
  });

  it('rejects an expired token', async () => {
    const token = await jwt.signAsync({ sub: 'user-1' }, { secret: SECRET, expiresIn: '-1s' });
    await expect(service.validate(`Bearer ${token}`)).rejects.toBeInstanceOf(UnauthorizedException);
  });

  it('rejects a token with no subject', async () => {
    const token = await sign({ userPermissions: [{ organizationId: 'org-1', permissions: [] }] });
    await expect(service.validate(`Bearer ${token}`)).rejects.toBeInstanceOf(UnauthorizedException);
  });

  it('rejects a non-Bearer Authorization header before verifying (HIGH-3)', async () => {
    await expect(service.validate('Basic abc')).rejects.toBeInstanceOf(UnauthorizedException);
    await expect(service.validate('Bearer bad\r\ninjected')).rejects.toBeInstanceOf(UnauthorizedException);
  });
});

// SSE-TEST-001: exercise the verifier with the REAL production JwtModule options
// (buildJwtModuleOptions), not a hand-built JwtService — so the HS256 algorithm
// pin (SEC-4) is actually tested. A token signed with a different algorithm but
// the SAME secret must be rejected.
describe('TokenValidatorService with the REAL JwtModule options (SSE-TEST-001, SEC-4 algorithm pin)', () => {
  const REAL_SECRET = 'a'.repeat(48);
  const realOptions = buildJwtModuleOptions('production', REAL_SECRET);
  const realJwt = new JwtService(realOptions);
  const service = new TokenValidatorService(realJwt);

  it('accepts an HS256-signed token (the pinned algorithm)', async () => {
    const token = await realJwt.signAsync({ sub: 'user-hs256' }, { secret: REAL_SECRET, expiresIn: '15m', algorithm: 'HS256' });
    await expect(service.validate(`Bearer ${token}`)).resolves.toMatchObject({ userId: 'user-hs256' });
  });

  it('REJECTS a token signed with HS512 even though the secret matches (algorithm pin enforced)', async () => {
    const token = await realJwt.signAsync({ sub: 'user-hs512' }, { secret: REAL_SECRET, algorithm: 'HS512' });
    await expect(service.validate(`Bearer ${token}`)).rejects.toBeInstanceOf(UnauthorizedException);
  });
});
