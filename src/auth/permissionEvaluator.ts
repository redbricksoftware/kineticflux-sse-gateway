import { PermissionENUM } from '@kineticflux/shared-dto/enums/permission.enum';

export interface UserPermissionEntry {
  /** Scope for these permissions. Null = platform-level grant (applies to every org). */
  organizationId: string | null;
  permissions: PermissionENUM[];
}

export interface EvaluatedUser {
  userPermissions?: UserPermissionEntry[];
}

export interface EvaluateOptions {
  requireAny?: PermissionENUM[];
  requireAll?: PermissionENUM[];
}

/**
 * Permissions the `SUPER_ADMIN_SUPER_ADMIN` wildcard must NOT auto-satisfy.
 * MIRRORS svc/src/auth/services/platformExcludedPermissions.ts. Kept in sync
 * by hand (same pattern this gateway already uses for the internal-HMAC
 * canonical string — see the SEC-3 oracle comment in runOwnership.service.ts).
 * This gateway only ever checks FLOW_READ today, which is not in this set, but
 * mirroring the full svc semantics keeps the two verifiers of the same access
 * token from silently diverging as more permissions are checked here later.
 */
const WILDCARD_EXEMPT_PERMISSIONS: ReadonlySet<PermissionENUM> = new Set([PermissionENUM.MANAGE_ORG_VAULT, PermissionENUM.VIEW_ORG_VAULT_STATUS]);

/**
 * MIRRORS svc/src/auth/services/permission-evaluator.ts (evaluateUserPermissions).
 *
 * SSE-ARCH-001: the gateway previously granted SSE access on bare org
 * membership, while svc's identical route (RunEventsController) requires
 * FLOW_READ via this same evaluator — a genuine authorization-model
 * divergence on the same logical route. This port closes that gap without
 * a cross-repo shared-dto change (out of scope for this fix; tracked as a
 * follow-up per the finding's suggested direction: "Ideally move svc's pure
 * evaluateUserPermissions helper into shared-dto so both verifiers share one
 * evaluator").
 *
 * Platform-scoped entries (`organizationId: null`) apply to every org, and
 * `SUPER_ADMIN_SUPER_ADMIN` short-circuits to true — both honored here so a
 * platform admin who passes svc's gate also passes the gateway's.
 *
 * Pure: no DI, no IO.
 */
export function evaluateUserPermissions(user: EvaluatedUser, organizationId: string | null, opts: EvaluateOptions): boolean {
  const entries = user.userPermissions ?? [];
  const effective: PermissionENUM[] = entries.filter((entry) => entry.organizationId === null || (organizationId !== null && entry.organizationId === organizationId)).flatMap((entry) => entry.permissions ?? []);

  const requireAny = opts.requireAny ?? [];
  const requireAll = opts.requireAll ?? [];

  const touchesExemptPermission = requireAny.some((p) => WILDCARD_EXEMPT_PERMISSIONS.has(p)) || requireAll.some((p) => WILDCARD_EXEMPT_PERMISSIONS.has(p));
  if (!touchesExemptPermission && effective.includes(PermissionENUM.SUPER_ADMIN_SUPER_ADMIN)) return true;

  if (requireAny.length === 0 && requireAll.length === 0) return false;

  const anyOk = requireAny.length === 0 || effective.some((p) => requireAny.includes(p));
  const allOk = requireAll.length === 0 || requireAll.every((p) => effective.includes(p));

  return anyOk && allOk;
}
