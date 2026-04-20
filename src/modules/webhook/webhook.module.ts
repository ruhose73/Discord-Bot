import { Module } from '@nestjs/common';

import { AmqpModule } from 'src/clients/amqp/amqp.module';
import { DiscordModule } from 'src/clients/discord/discord.module';

import { WebhookConsumerService } from './webhook-consumer.service';
import { WEBHOOK_CONFIG, webhookConfig } from '../../config/webhook.config';
import { WebhookQueueService } from './webhook-queue.service';

@Module({
  imports: [AmqpModule, DiscordModule],
  providers: [
    {
      provide: WEBHOOK_CONFIG,
      useValue: webhookConfig,
    },
    WebhookQueueService,
    WebhookConsumerService,
  ],
  exports: [WEBHOOK_CONFIG, WebhookQueueService],
})
export class WebhookModule {}
