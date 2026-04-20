import { Logger, ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { ConfigService } from '@nestjs/config';
import { AppModule } from './app.module';

export const bootstrap = async () => {
  const logger = new Logger(AppModule.name);
  try {
    const app = await NestFactory.create(AppModule);

    app.enableShutdownHooks();
    app.enableCors();

    app.useGlobalPipes(
      new ValidationPipe({
        transform: true,
        whitelist: true,
        forbidNonWhitelisted: true,
      }),
    );

    const configService = app.get(ConfigService);
    const PORT = configService.getOrThrow('PORT');

    await app.listen(PORT);

    logger.log(`Application is running on: http://localhost:${PORT}`);
  } catch (err) {
    logger.error('FATAL ERROR:', err);
    process.exit(1);
  }
};

bootstrap();
