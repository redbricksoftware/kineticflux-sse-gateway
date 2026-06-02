import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import helmet from 'helmet';
import { KFLogger } from '@kineticflux/logger';
import { AppModule } from './app.module.js';
import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken } from './bootValidation.js';
import { SERVICE_NAME } from './constants.js';

async function bootstrap(): Promise<void> {
  validateSvcInternalUrl(process.env.SVC_INTERNAL_URL);
  validateSvcInternalToken(process.env.SVC_INTERNAL_TOKEN);
  validateJwtAccessSecret(process.env.JWT_ACCESS_SECRET);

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
