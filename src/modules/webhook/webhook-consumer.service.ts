import { HttpStatus, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { ConsumeMessage } from 'amqplib';

import { WebhookMessageDto } from 'src/clients/amqp/dto/webhook-message.dto';
import { DiscordClient } from 'src/clients/discord/discord.client';

import type { WebhookConfig } from '../../config/webhook.config';
import { WEBHOOK_CONFIG } from '../../config/webhook.config';
import { WebhookQueueService } from './webhook-queue.service';
// import { AmqpClient } from 'src/clients/amqp/amqp.client';

const MAX_BACKOFF_MS = 30000;

@Injectable()
export class WebhookConsumerService implements OnModuleInit {
  private readonly logger = new Logger(WebhookConsumerService.name);

  /**
   * Tracks the earliest timestamp (ms since epoch) at which each webhook URL
   * may be called again. Keyed by webhookUrl (= Discord channel).
   */
  private readonly channelCooldowns = new Map<string, number>();

  constructor(
    // private readonly amqpClient: AmqpClient,
    private readonly webhookQueueService: WebhookQueueService,
    private readonly discordClient: DiscordClient,
    @Inject(WEBHOOK_CONFIG) private readonly config: WebhookConfig,
  ) {}

  /**
   * Registers the push consumer on `webhook.queue` when the module starts.
   */
  async onModuleInit(): Promise<void> {
    await this.webhookQueueService.waitForTopology();
    await this.webhookQueueService.consumeWebhooks((msg) => this.handleMessage(msg));
    this.logger.log('Webhook consumer started');
  }

  private async handleMessage(msg: ConsumeMessage): Promise<void> {
    let message: WebhookMessageDto;

    try {
      message = JSON.parse(msg.content.toString()) as WebhookMessageDto;
    } catch (err) {
      this.logger.error('Failed to parse webhook message, discarding', (err as Error).stack);
      this.webhookQueueService.ackMessage(msg);
      return;
    }

    // Proactive per-channel rate limiting: sleep for the remaining cooldown
    // instead of re-queuing. With prefetch(1) the consumer is the only active
    // slot, so sleeping here holds the message in-flight and lets us send
    // immediately after the window opens — no round-trip to a retry queue.
    const cooldownMs = this.getRemainingCooldown(message.webhookUrl);
    if (cooldownMs > 0) {
      this.logger.debug(`Channel cooldown active, waiting ${cooldownMs}ms: ${message.webhookUrl}`);
      await new Promise<void>((resolve) => setTimeout(resolve, cooldownMs));
    }

    // Reserve the channel for the standard inter-send interval before making
    // the HTTP call, so that a concurrent message for the same channel is
    // immediately re-queued rather than racing to send.
    this.setCooldown(message.webhookUrl, this.config.sendIntervalMs);

    const result = await this.discordClient.send(message.webhookUrl, message.payload);

    if (result.status === HttpStatus.TOO_MANY_REQUESTS) {
      const delayMs = result.retryAfter !== null ? result.retryAfter * 1000 : this.config.defaultRetryDelayMs;
      // Discord's authoritative backoff overrides the proactive cooldown we set above.
      this.setCooldown(message.webhookUrl, delayMs);
      await this.scheduleRetry(msg, message, delayMs);
      this.logger.warn(
        `Webhook rate limited, retry in ${delayMs}ms (attempt ${message.attemptCount + 1}/${message.maxAttempts})`,
      );
      return;
    }

    if (result.status === HttpStatus.BAD_REQUEST) {
      await this.webhookQueueService.deadLetterMessage(msg, message);
      this.logger.warn(`Webhook bad request, sent to DLX: ${message.webhookUrl}`);
      return;
    }

    if (result.status === 0 || result.status >= HttpStatus.INTERNAL_SERVER_ERROR) {
      const backoffMs = Math.min(message.attemptCount * 2000, MAX_BACKOFF_MS) || this.config.defaultRetryDelayMs;
      await this.scheduleRetry(msg, message, backoffMs);
      this.logger.warn(
        `Webhook failed (status ${result.status}), retry in ${backoffMs}ms (attempt ${message.attemptCount + 1}/${message.maxAttempts})`,
      );
      return;
    }

    // 2xx — success.
    this.webhookQueueService.ackMessage(msg);
    this.logger.log(`Webhook delivered: ${message.webhookUrl}`);
  }

  private async scheduleRetry(msg: ConsumeMessage, message: WebhookMessageDto, delayMs: number): Promise<void> {
    if (message.attemptCount < message.maxAttempts) {
      await this.webhookQueueService.retryMessage(msg, { ...message, attemptCount: message.attemptCount + 1 }, delayMs);
      return;
    }

    await this.webhookQueueService.deadLetterMessage(msg, message);
    this.logger.warn(`Webhook exhausted all ${message.maxAttempts} attempts, sent to DLX: ${message.webhookUrl}`);
  }

  private getRemainingCooldown(webhookUrl: string): number {
    const nextAllowed = this.channelCooldowns.get(webhookUrl) ?? 0;
    const remaining = Math.max(0, nextAllowed - Date.now());

    if (remaining === 0) {
      this.channelCooldowns.delete(webhookUrl);
    }

    return remaining;
  }

  private setCooldown(webhookUrl: string, delayMs: number): void {
    this.channelCooldowns.set(webhookUrl, Date.now() + delayMs);
  }
}
