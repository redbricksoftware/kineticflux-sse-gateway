/**
 * Jest `setupFiles` entry for the chaos tier — runs BEFORE any chaos spec module
 * is evaluated, which is the only point at which these two vars can still be set.
 *
 * `app.module.ts` calls `JwtModule.register(buildJwtModuleOptions())` inside its
 * `@Module({...})` decorator argument, so the JWT secret is captured at MODULE
 * IMPORT time — not at DI time. A spec that set `process.env.JWT_ACCESS_SECRET`
 * in `beforeAll` would boot a gateway configured with the dev fallback and 401
 * every token it mints. Setting it here closes that ordering hazard for every
 * spec in the tier at once.
 *
 * NODE_ENV=test keeps the gateway on its non-production posture without taking
 * the `isDevelopmentEnv` dev-secret fallback (which would silently mask a
 * mis-set secret).
 */
process.env.NODE_ENV = 'test';
process.env.JWT_ACCESS_SECRET = 'chaos-tier-access-secret-at-least-32-chars';
