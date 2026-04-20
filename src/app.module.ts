import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { ScheduleModule } from '@nestjs/schedule';

import { envValidate } from './env.validation';
import { AmqpModule } from './clients/amqp/amqp.module';
import { WebhookModule } from './modules/webhook/webhook.module';
import { WebhookProducerModule } from './modules/webhook-producer/webhook-producer.module';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      envFilePath: ['.env'],
      validate: envValidate,
    }),
    ScheduleModule.forRoot(),
    AmqpModule,
    WebhookModule,
    WebhookProducerModule,
  ],
})
export class AppModule {}
