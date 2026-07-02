import { JwtService } from '@nestjs/jwt';
import { UnauthorizedException } from '@nestjs/common';
import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { TokenValidatorService } from './tokenValidator.service.js';

const SECRET = 'test-secret';

describe('TokenValidatorService (local JWT verify, MEDIUM-3)', () => {
  const jwt = new JwtService({ secret: SECRET });
  const service = new TokenValidatorService(jwt);

  const sign = (payload: object) => jwt.signAsync(payload, { secret: SECRET });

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
      userPermissions: [
        { organizationId: 'org-1', permissions: [PermissionENUM.FLOW_READ] },
        { organizationId: 'org-2', permissions: [] },
        { organizationId: null, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] },
      ],
    });
  });

  it('defaults a missing/malformed permissions array on an entry to empty rather than dropping the entry', async () => {
    const token = await sign({ sub: 'user-1', userPermissions: [{ organizationId: 'org-1' }] });
    await expect(service.validate(`Bearer ${token}`)).resolves.toEqual({
      userId: 'user-1',
      userPermissions: [{ organizationId: 'org-1', permissions: [] }],
    });
  });

  it('returns empty userPermissions when the token carries no scopes', async () => {
    const token = await sign({ sub: 'user-1', userPermissions: [] });
    await expect(service.validate(`Bearer ${token}`)).resolves.toEqual({
      userId: 'user-1',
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
