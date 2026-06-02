import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import helmet from 'helmet';
import { json } from 'express';
import { KFLogger } from '@kineticflux/logger';
import { AppModule } from './app.module.js';
import { validateSvcInternalUrl, requireCorsOrigins, validateJwtAccessSecret, validateSvcInternalToken } from './bootValidation.js';
import { GlobalExceptionFilter } from './httpException.filter.js';

async function bootstrap(): Promise<void> {
  validateSvcInternalUrl(process.env.SVC_INTERNAL_URL);
  validateSvcInternalToken(process.env.SVC_INTERNAL_TOKEN);
  validateJwtAccessSecret(process.env.JWT_ACCESS_SECRET);

  const isDev = process.env.NODE_ENV === 'development';
  const origins = requireCorsOrigins(process.env.CORS_ALLOWED_ORIGINS);

  const logger = new KFLogger({ service: 'sse-gateway' });

  const app = await NestFactory.create(AppModule, { bufferLogs: true });
  app.useLogger(logger);

  app.use(helmet()); // also strips X-Powered-By
  app.enableCors({
    origin: isDev ? true : origins, // strict allowlist in non-dev; no '*' reflection
    credentials: true,
  });
  app.use(json({ limit: '16kb' })); // SSE is GET-only; defence-in-depth
  app.useGlobalFilters(new GlobalExceptionFilter());

  const port = process.env.SSE_GATEWAY_PORT ?? 3003;
  await app.listen(port);
  logger.log(`sse-gateway listening on :${port}`);
}
void bootstrap();
