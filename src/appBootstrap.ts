import { KFLogger } from '@kineticflux/logger';
import helmet from 'helmet';
import type { INestApplication, NestApplicationOptions } from '@nestjs/common';
import { SERVICE_NAME } from './constants.js';
import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken, validateNumericEnv, validateSessionCapWithinTokenTtl, isDevelopmentEnv, DEFAULT_MAX_SESSION_MS, type BootWarnLogger } from './bootValidation.js';

/**
 * Boot-time env validation, extracted from main.ts so the ordered validator
 * sequence has a regression net (SSE-TEST-002) — inlined in bootstrap() it had
 * zero coverage, so deleting a validate* call would ship green. Throws on the
 * first invalid/missing required var.
 *
 * `logger` is threaded through to the one validator that can WARN rather than throw
 * (validateSessionCapWithinTokenTtl, in an explicit dev/test env). main.ts passes its
 * bootstrap logger so the warning surfaces on the same channel as every other boot log.
 */
export function validateBootEnv(env: NodeJS.ProcessEnv = process.env, logger?: BootWarnLogger): void {
  const nodeEnv = env.NODE_ENV;
  validateSvcInternalUrl(env.SVC_INTERNAL_URL, nodeEnv);
  validateSvcInternalToken(env.SSE_GATEWAY_INTERNAL_TOKEN || env.SVC_INTERNAL_TOKEN, nodeEnv);
  validateJwtAccessSecret(env.JWT_ACCESS_SECRET, nodeEnv);
  if (!env.JWT_ACCESS_SECRET && isDevelopmentEnv(nodeEnv)) {
    (logger ?? new KFLogger({ service: SERVICE_NAME })).warn('JWT_ACCESS_SECRET is not set, so the development default is used. If svc has its own, every live stream is refused with 401.');
  }

  // SSE-GW-11/SSE-GW-7: numeric tuning envs — a typo'd value fails boot rather
  // than silently becoming a NaN-interval busy-loop or zero-cap at runtime.
  validateNumericEnv('SSE_PER_ORG_LIMIT', env.SSE_PER_ORG_LIMIT, 50);
  validateNumericEnv('SSE_HEARTBEAT_MS', env.SSE_HEARTBEAT_MS, 15_000);
  validateNumericEnv('SSE_IDLE_TIMEOUT_MS', env.SSE_IDLE_TIMEOUT_MS, 600_000);
  // SSE-SEC-001 Part A: absolute SSE session cap (bounds revoked-token staleness).
  // MUST be <= the access-token TTL; a typo fails boot like the sibling tuning envs.
  validateNumericEnv('SSE_MAX_SESSION_MS', env.SSE_MAX_SESSION_MS, DEFAULT_MAX_SESSION_MS);
  // SSE-BUG-002 part 2: deadline on the first-writer Redis SUBSCRIBE. Keep it well
  // below SSE_IDLE_TIMEOUT_MS — it exists to convert a wedged subscriber into the
  // fail-fast long before the idle reaper would notice.
  validateNumericEnv('SSE_SUBSCRIBE_TIMEOUT_MS', env.SSE_SUBSCRIBE_TIMEOUT_MS, 10_000);
  validateNumericEnv('SVC_INTERNAL_TIMEOUT_MS', env.SVC_INTERNAL_TIMEOUT_MS, 5000);
  validateNumericEnv('SVC_RUN_OWNER_CACHE_TTL_MS', env.SVC_RUN_OWNER_CACHE_TTL_MS, 5 * 60 * 1000);
  validateNumericEnv('SVC_RUN_OWNER_NEG_CACHE_TTL_MS', env.SVC_RUN_OWNER_NEG_CACHE_TTL_MS, 5000);
  // RES-SSE-3: TTL for the cached "svc unreachable" ownership-lookup marker —
  // deliberately wider than the real-404 SVC_RUN_OWNER_NEG_CACHE_TTL_MS above
  // (runOwnership.service.ts, `infraNegCacheTtlMs`).
  validateNumericEnv('SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS', env.SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS, 15_000);
  validateNumericEnv('SVC_RUN_OWNER_MAX_MISSES', env.SVC_RUN_OWNER_MAX_MISSES, 20);
  validateNumericEnv('SVC_RUN_OWNER_MISS_WINDOW_MS', env.SVC_RUN_OWNER_MISS_WINDOW_MS, 60_000);
  // RW-POLISH-sse-3: SVC_RUN_OWNER_CACHE_MAX_SIZE / SVC_RUN_OWNER_MISS_COUNTER_MAX_SIZE
  // (SSE-SEC-005 / SSE-SEC-004) were hard caps on the ownership cache's and the
  // miss-rate limiter's per-process in-memory Maps. Both are now Redis-backed
  // (runOwnership.service.ts) — Redis TTL governs key lifetime natively, so
  // there is no JS-side Map to bound and these envs no longer apply.
  // Class-expansion of SSE-SEC-005: the only other numeric tuning env using a
  // silent-fallback Number(...) pattern with no boot validation (redisClients.provider.ts).
  validateNumericEnv('SSE_REDIS_COMMAND_TIMEOUT_MS', env.SSE_REDIS_COMMAND_TIMEOUT_MS, 5000);
  // RES-SSE-3: timeout for /ready's svc-reachability probe (health.controller.ts).
  validateNumericEnv('SVC_HEALTH_TIMEOUT_MS', env.SVC_HEALTH_TIMEOUT_MS, 1500);
  // RES-SSE-4a: bounded grace window for the SIGTERM drain (sseFanout.service.ts
  // beforeApplicationShutdown).
  validateNumericEnv('SHUTDOWN_DRAIN_MS', env.SHUTDOWN_DRAIN_MS, 4000);
  // RES-SSE-4b: process-wide soft connection ceiling (sseFanout.service.ts).
  validateNumericEnv('MAX_TOTAL_CONNECTIONS', env.MAX_TOTAL_CONNECTIONS, 2000);

  // Cross-check the absolute SSE session cap against the access-token TTL (SSE-SEC-001
  // Part A / ssefanoutser-1-4 + ssefanoutser-1-2). When ACCESS_TOKEN_TTL_MS is supplied,
  // fail boot if the cap exceeds it. When it is unset, a cap RAISED beyond the shipped
  // default still fails boot in a deployed env (fail-safe) / warns in dev — the aligned
  // default (or any lower cap) boots clean with no cross-service dependency.
  validateSessionCapWithinTokenTtl(env.SSE_MAX_SESSION_MS, env.ACCESS_TOKEN_TTL_MS, nodeEnv, logger);
}

/**
 * Options passed to NestFactory.create.
 *
 * SSE-PERF-003: `forceCloseConnections: true` so a SIGTERM (app.close() via
 * enableShutdownHooks) does NOT hang on the never-ending SSE responses.
 * server.close() waits for all in-flight responses to finish, and SSE streams
 * never finish — without this flag even one open stream stalls shutdown until
 * SIGKILL, skipping per-connection cleanup and leaking per-org slots.
 */
export function nestFactoryOptions(): NestApplicationOptions {
  return { bufferLogs: true, forceCloseConnections: true };
}

/**
 * Applies the post-create security middleware — helmet + the strict CORS
 * allowlist (one of the two documented CSRF/origin layers). Extracted + exported
 * so the dev-vs-prod origin decision is testable (SSE-TEST-002); a flipped
 * ternary or a removed helmet() had no regression net inlined in bootstrap().
 */
export function configureApp(app: INestApplication, env: NodeJS.ProcessEnv = process.env): void {
  // SSE-GW-12: helmet defaults (strips X-Powered-By, adds X-Content-Type-Options,
  // etc.). This service returns only JSON/text/event-stream, so the default CSP is
  // a no-op for its content types; HSTS is managed at the TLS-terminating edge.
  app.use(helmet());

  const isDev = isDevelopmentEnv(env.NODE_ENV);
  // Throws in non-dev when CORS_ALLOWED_ORIGINS is unset (fail boot before listen).
  const origins = requireCorsOrigins(env.CORS_ALLOWED_ORIGINS, env.NODE_ENV);
  // Strict allowlist in non-dev; no '*' reflection. The gateway authenticates
  // exclusively via the Authorization header and sets no cookies, so credentials
  // are intentionally NOT enabled (sse-gateway-01-F4).
  // web is on another origin, and a browser hides Retry-After from it unless it is named here:
  // web would then come back too early. (svc-982-01)
  app.enableCors({ origin: isDev ? true : origins, exposedHeaders: ['Retry-After'] });
}
