import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);
  const port = process.env.SSE_GATEWAY_PORT ?? 3002;
  await app.listen(port);
  console.log(`sse-gateway listening on :${port}`);
}
void bootstrap();
