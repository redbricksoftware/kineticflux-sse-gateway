import type { JwtModuleOptions } from '@nestjs/jwt';
import { isDevelopmentEnv } from '../bootValidation.js';

/**
 * Builds the JwtModule options the gateway registers to verify svc-issued ACCESS
 * tokens. Extracted from app.module so the security-relevant configuration —
 * the HS256 algorithm pin (SEC-4) and the dev-only 'dev-access-secret' fallback
 * — is unit-testable (SSE-TEST-001); inlined in the module it had zero coverage,
 * so removing the algorithm pin or breaking the dev fallback would ship green.
 *
 * - `secret` MUST equal svc's JWT_ACCESS_SECRET (svc auth.module
 *   ACCESS_TOKEN_SECRET_INJECT). The 'dev-access-secret' default is applied ONLY
 *   in development; prod/staging fall through to `undefined`, and
 *   validateJwtAccessSecret has already thrown before listen() there. The dev
 *   check is normalized (isDevelopmentEnv — trim + lowercase) so it agrees with
 *   validateJwtAccessSecret's own bypass: a mis-cased local NODE_ENV
 *   ('Development') that skips the boot secret requirement must ALSO take the
 *   dev-secret fallback here, or the module would boot with `secret: undefined`
 *   and fail every token verification (bootvalidati-1-3).
 * - `verifyOptions.algorithms: ['HS256']` pins the algorithm so a token signed
 *   with any other alg is rejected (SEC-4). Issuer/audience are intentionally NOT
 *   verified because svc does not stamp them (SSE-GW-4).
 */
export function buildJwtModuleOptions(nodeEnv: string | undefined = process.env.NODE_ENV, secret: string | undefined = process.env.JWT_ACCESS_SECRET): JwtModuleOptions {
  return {
    // `||`: a name left empty in `.env` counts as not set.
    secret: secret || (isDevelopmentEnv(nodeEnv) ? 'dev-access-secret' : undefined),
    verifyOptions: { algorithms: ['HS256'] },
  };
}
