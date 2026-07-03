import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { KFLogger } from '@kineticflux/logger';
import { AppModule } from './app.module.js';
import { validateBootEnv, nestFactoryOptions, configureApp } from './appBootstrap.js';
import { SERVICE_NAME } from './constants.js';

async function bootstrap(): Promise<void> {
  // Ordered, unit-tested boot-env validation (SSE-TEST-002).
  validateBootEnv();

  // Separate bootstrap logger — needed before the DI graph is up; the module provides another for injection.
  const logger = new KFLogger({ service: SERVICE_NAME });

  // nestFactoryOptions() carries forceCloseConnections (SSE-PERF-003) so SIGTERM
  // does not hang on open SSE streams.
  const app = await NestFactory.create(AppModule, nestFactoryOptions());
  app.useLogger(logger);

  // helmet + strict CORS allowlist (unit-tested in appBootstrap.spec.ts).
  configureApp(app);

  app.enableShutdownHooks();

  const port = Number(process.env.SSE_GATEWAY_PORT) || 3003;
  await app.listen(port);
  logger.log(`sse-gateway listening on :${port}`);
}
void bootstrap();
