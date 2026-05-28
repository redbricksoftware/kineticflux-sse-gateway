import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { validateSvcInternalUrl } from './bootValidation';

async function bootstrap(): Promise<void> {
  validateSvcInternalUrl(process.env.SVC_INTERNAL_URL);
  const app = await NestFactory.create(AppModule);
  const port = process.env.SSE_GATEWAY_PORT ?? 3002;
  await app.listen(port);
  console.log(`sse-gateway listening on :${port}`);
}
void bootstrap();
