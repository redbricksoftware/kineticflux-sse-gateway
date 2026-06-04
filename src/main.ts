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

  app.use(helmet()); // also strips X-Powered-By
  app.enableCors({
    origin: isDev ? true : origins, // strict allowlist in non-dev; no '*' reflection
    credentials: true,
  });

  app.enableShutdownHooks();

  const port = Number(process.env.SSE_GATEWAY_PORT) || 3003;
  await app.listen(port);
  logger.log(`sse-gateway listening on :${port}`);
}
void bootstrap();
