import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { Logger } from '@nestjs/common';

async function bootstrap() {
  const logger = new Logger('Bootstrap');

  const app = await NestFactory.create(AppModule, {
    logger: ['log', 'error', 'warn', 'debug'],
  });

  // CORS — allow Next.js dev server and production domain
  app.enableCors({
    origin: ['http://localhost:3000', 'http://localhost:3001'],
    credentials: true,
  });

  const port = process.env.PORT ?? 4000;
  await app.listen(port);

  logger.log(`🚀 API running at http://localhost:${port}/graphql`);
  logger.log(`🔌 GraphQL WS at  ws://localhost:${port}/graphql`);
}

bootstrap();