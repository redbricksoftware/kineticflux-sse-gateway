import type { JwtModuleOptions } from '@nestjs/jwt';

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
 *   validateJwtAccessSecret has already thrown before listen() there.
 * - `verifyOptions.algorithms: ['HS256']` pins the algorithm so a token signed
 *   with any other alg is rejected (SEC-4). Issuer/audience are intentionally NOT
 *   verified because svc does not stamp them (SSE-GW-4).
 */
export function buildJwtModuleOptions(nodeEnv: string | undefined = process.env.NODE_ENV, secret: string | undefined = process.env.JWT_ACCESS_SECRET): JwtModuleOptions {
  return {
    secret: secret ?? (nodeEnv === 'development' ? 'dev-access-secret' : undefined),
    verifyOptions: { algorithms: ['HS256'] },
  };
}
