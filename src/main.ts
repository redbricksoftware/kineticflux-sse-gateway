import 'reflect-metadata';
import './loadEnvFile.js';
import { NestFactory } from '@nestjs/core';
import { KFLogger } from '@kineticflux/logger';
import { AppModule } from './app.module.js';
import { validateBootEnv, nestFactoryOptions, configureApp } from './appBootstrap.js';
import { validateNumericEnv } from './bootValidation.js';
import { SERVICE_NAME } from './constants.js';
import { installProcessGuards } from './process-guards.js';

async function bootstrap(): Promise<void> {
  // Separate bootstrap logger — needed before the DI graph is up; the module provides
  // another for injection. Created FIRST so validateBootEnv can route its one WARN path
  // (session-cap-vs-TTL in dev/test) through the same channel as every other boot log.
  const logger = new KFLogger({ service: SERVICE_NAME });

  // Ordered, unit-tested boot-env validation (SSE-TEST-002).
  validateBootEnv(process.env, logger);

  // SSE-QUAL-008/SSE-BUG-010: validate the listen port through the same helper as
  // every other numeric env so a typo (e.g. SSE_GATEWAY_PORT=33o3) fails boot
  // rather than silently falling back to :3003.
  const port = validateNumericEnv('SSE_GATEWAY_PORT', process.env.SSE_GATEWAY_PORT, 3003);

  // nestFactoryOptions() carries forceCloseConnections (SSE-PERF-003) so SIGTERM
  // does not hang on open SSE streams.
  const app = await NestFactory.create(AppModule, nestFactoryOptions());
  app.useLogger(logger);

  // helmet + strict CORS allowlist (unit-tested in appBootstrap.spec.ts).
  configureApp(app);

  app.enableShutdownHooks();

  await app.listen(port);
  logger.log(`sse-gateway listening on :${port}`);
}

// RES-SSE-1: catches stray rejections/exceptions in the RUNTIME path (after
// boot) that would otherwise crash the process and sever every active SSE
// stream with zero drain. Installed synchronously, before bootstrap() is even
// invoked, so nothing in the boot path runs unguarded. Deliberately separate
// from the SSE-BUG-011 catch below, which is boot-only and produces a more
// specific, structured log for a failed bootstrap() rather than the generic
// fatal-crash message these guards emit.
installProcessGuards();

// SSE-BUG-011: surface a boot/misconfig failure as an explicit, structured fatal
// exit rather than letting the rejected promise die via the unhandled-rejection
// machinery (noisier, non-deterministic exit path).
bootstrap().catch((err: unknown) => {
  new KFLogger({ service: SERVICE_NAME }).error('sse-gateway failed to start', { err });
  process.exit(1);
});
