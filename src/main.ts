import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import helmet from 'helmet';
import { KFLogger } from '@kineticflux/logger';
import { AppModule } from './app.module.js';
import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken, validateNumericEnv } from './bootValidation.js';
import { SERVICE_NAME } from './constants.js';

async function bootstrap(): Promise<void> {
  validateSvcInternalUrl(process.env.SVC_INTERNAL_URL);
  validateSvcInternalToken(process.env.SVC_INTERNAL_TOKEN);
  validateJwtAccessSecret(process.env.JWT_ACCESS_SECRET);

  // SSE-GW-11/SSE-GW-7: Validate numeric tuning envs at boot so a typo'd value
  // causes a clear failure rather than a silent NaN-interval busy-loop or zero-cap.
  validateNumericEnv('SSE_PER_ORG_LIMIT', process.env.SSE_PER_ORG_LIMIT, 50);
  validateNumericEnv('SSE_HEARTBEAT_MS', process.env.SSE_HEARTBEAT_MS, 15_000);
  validateNumericEnv('SSE_IDLE_TIMEOUT_MS', process.env.SSE_IDLE_TIMEOUT_MS, 600_000);
  validateNumericEnv('SVC_INTERNAL_TIMEOUT_MS', process.env.SVC_INTERNAL_TIMEOUT_MS, 5000);
  validateNumericEnv('SVC_RUN_OWNER_CACHE_TTL_MS', process.env.SVC_RUN_OWNER_CACHE_TTL_MS, 5 * 60 * 1000);
  validateNumericEnv('SVC_RUN_OWNER_NEG_CACHE_TTL_MS', process.env.SVC_RUN_OWNER_NEG_CACHE_TTL_MS, 5000);
  validateNumericEnv('SVC_RUN_OWNER_MAX_MISSES', process.env.SVC_RUN_OWNER_MAX_MISSES, 20);
  validateNumericEnv('SVC_RUN_OWNER_MISS_WINDOW_MS', process.env.SVC_RUN_OWNER_MISS_WINDOW_MS, 60_000);

  const isDev = process.env.NODE_ENV === 'development';
  const origins = requireCorsOrigins(process.env.CORS_ALLOWED_ORIGINS);

  // Separate bootstrap logger — needed before the DI graph is up; the module provides another for injection.
  const logger = new KFLogger({ service: SERVICE_NAME });

  const app = await NestFactory.create(AppModule, { bufferLogs: true });
  app.useLogger(logger);

  // SSE-GW-12: helmet() with defaults provides useful hardening even for an
  // API-only service (strips X-Powered-By, adds X-Content-Type-Options, etc.).
  // This service returns only JSON and text/event-stream — never HTML — so the
  // default CSP is a no-op for these content types. HSTS is managed at the
  // TLS-terminating LB/edge; helmet's Strict-Transport-Security header is harmless
  // behind a proxy (duplicate HSTS is additive, not conflicting) but should be
  // confirmed against the deployment's edge config. No custom helmet config is
  // required unless the edge strips/overrides these headers in a conflicting way.
  app.use(helmet()); // also strips X-Powered-By
  // sse-gateway-01-F4: the gateway authenticates EXCLUSIVELY via the
  // `Authorization: Bearer` header (SseAuthGuard → TokenValidatorService); it reads
  // no cookies and sets none. `credentials: true` would instruct browsers to send
  // cookies/credentials — granting nothing this service uses while advertising a
  // cookie-bearing trust model it does not have (and, with dev's `origin: true`,
  // it is the wildcard+credentials combination CORS forbids). Keep the strict
  // origin allowlist; do NOT set credentials unless/until a cookie is actually used.
  app.enableCors({
    origin: isDev ? true : origins, // strict allowlist in non-dev; no '*' reflection
  });

  app.enableShutdownHooks();

  const port = Number(process.env.SSE_GATEWAY_PORT) || 3003;
  await app.listen(port);
  logger.log(`sse-gateway listening on :${port}`);
}
void bootstrap();
