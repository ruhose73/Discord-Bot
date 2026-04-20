import { Inject, Injectable, Logger } from '@nestjs/common';
import { Cron } from '@nestjs/schedule';
import { randomUUID } from 'crypto';

import { WebhookMessageDto } from 'src/clients/amqp/dto/webhook-message.dto';

import type { WebhookConfig } from '../../config/webhook.config';
import { WEBHOOK_CONFIG } from '../../config/webhook.config';
import { WebhookQueueService } from '../webhook/webhook-queue.service';

const EMBED_COLOR_GREEN = 0x57f287;

@Injectable()
export class WebhookProducerService {
  private readonly logger = new Logger(WebhookProducerService.name);

  private readonly minMessages = 1;
  private readonly maxMessages = 60;

  constructor(
    private readonly webhookQueueService: WebhookQueueService,
    @Inject(WEBHOOK_CONFIG) private readonly config: WebhookConfig,
  ) {}

  /**
   * Generates a random-sized batch of test webhook messages and publishes them all to the queue.
   * Runs every 30 seconds. Batch size is uniformly distributed between {@link minMessages} and {@link maxMessages}.
   */
  @Cron('*/30 * * * * *')
  async publishBatch(): Promise<void> {
    const count = Math.floor(Math.random() * (this.maxMessages - this.minMessages + 1)) + this.minMessages;
    this.logger.log(`Publishing batch of ${count} webhook messages`, WebhookProducerService.name);

    try {
      await Promise.all(
        Array.from({ length: count }, (_, i) =>
          this.webhookQueueService.publishWebhook(this.buildMessage(i + 1, count)),
        ),
      );
    } catch (err) {
      this.logger.error('Failed to publish webhook batch', (err as Error).stack, WebhookProducerService.name);
    }
  }

  /**
   * Builds a single test webhook message simulating a user-registration event.
   * @param index - 1-based position of the message within the current batch.
   * @param batchSize - Total messages in this batch (used in embed footer for traceability).
   */
  private buildMessage(index: number, batchSize: number): WebhookMessageDto {
    const userId = randomUUID();

    return {
      webhookUrl: this.config.webhookUrl,
      payload: {
        embeds: [
          {
            title: 'New User Registration',
            description: `User \`${userId}\` has successfully registered.`,
            color: EMBED_COLOR_GREEN,
            footer: { text: `Message ${index}/${batchSize}` },
          },
        ],
      },
      attemptCount: 0,
      maxAttempts: this.config.maxAttempts,
    };
  }
}
