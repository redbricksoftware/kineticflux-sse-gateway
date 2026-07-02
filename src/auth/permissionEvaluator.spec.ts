import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';
import { evaluateUserPermissions } from './permissionEvaluator.js';

const ORG_A = 'org-a';
const ORG_B = 'org-b';

describe('evaluateUserPermissions (SSE-ARCH-001, mirrors svc permission-evaluator)', () => {
  it('grants when the org-scoped entry carries the required permission', () => {
    const user = { userPermissions: [{ organizationId: ORG_A, permissions: [PermissionENUM.FLOW_READ] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(true);
  });

  it('denies when the org-scoped entry lacks the required permission', () => {
    const user = { userPermissions: [{ organizationId: ORG_A, permissions: [] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(false);
  });

  it('denies when the user has no entry at all for the requested org', () => {
    const user = { userPermissions: [{ organizationId: ORG_B, permissions: [PermissionENUM.FLOW_READ] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(false);
  });

  it('denies a user with no userPermissions at all', () => {
    expect(evaluateUserPermissions({}, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(false);
  });

  it('honors a platform-scoped (organizationId: null) grant for ANY org', () => {
    const user = { userPermissions: [{ organizationId: null, permissions: [PermissionENUM.FLOW_READ] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(true);
    expect(evaluateUserPermissions(user, ORG_B, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(true);
  });

  it('SUPER_ADMIN_SUPER_ADMIN wildcard short-circuits to true for an ordinary permission', () => {
    const user = { userPermissions: [{ organizationId: ORG_A, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(true);
  });

  it('SUPER_ADMIN_SUPER_ADMIN does NOT bypass a wildcard-exempt (vault) permission', () => {
    const user = { userPermissions: [{ organizationId: ORG_A, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.MANAGE_ORG_VAULT] })).toBe(false);
  });

  it('a null-org SUPER_ADMIN_SUPER_ADMIN grant also does not bypass a vault permission', () => {
    const user = { userPermissions: [{ organizationId: null, permissions: [PermissionENUM.SUPER_ADMIN_SUPER_ADMIN] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.MANAGE_ORG_VAULT] })).toBe(false);
  });

  it('requireAll enforces AND semantics across the effective permission set', () => {
    const user = { userPermissions: [{ organizationId: ORG_A, permissions: [PermissionENUM.FLOW_READ] }] };
    expect(evaluateUserPermissions(user, ORG_A, { requireAll: [PermissionENUM.FLOW_READ, PermissionENUM.FLOW_EDIT] })).toBe(false);
    expect(evaluateUserPermissions(user, ORG_A, { requireAll: [PermissionENUM.FLOW_READ] })).toBe(true);
  });

  it('denies when no requireAny/requireAll is given (no accidental open route)', () => {
    const user = { userPermissions: [{ organizationId: ORG_A, permissions: [PermissionENUM.FLOW_READ] }] };
    expect(evaluateUserPermissions(user, ORG_A, {})).toBe(false);
  });

  it('a grant scoped to a different org does not leak into this org (no cross-org bleed)', () => {
    const user = {
      userPermissions: [
        { organizationId: ORG_B, permissions: [PermissionENUM.FLOW_READ] },
        { organizationId: ORG_A, permissions: [] },
      ],
    };
    expect(evaluateUserPermissions(user, ORG_A, { requireAny: [PermissionENUM.FLOW_READ] })).toBe(false);
  });
});
