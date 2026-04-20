import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import type { ConsumeMessage, Message } from 'amqplib';
import { AmqpClient } from 'src/clients/amqp/amqp.client';

import {
  RETRY_QUEUE_LEVELS,
  WEBHOOK_DLX_QUEUE,
  WEBHOOK_EXCHANGE,
  WEBHOOK_QUEUE,
} from 'src/clients/amqp/amqp.constants';
import { WebhookMessageDto } from 'src/clients/amqp/dto/webhook-message.dto';

@Injectable()
export class WebhookQueueService implements OnModuleInit {
  private readonly logger = new Logger(WebhookQueueService.name);
  private readonly topologyReady: Promise<void>;
  private resolveTopology!: () => void;
  private rejectTopology!: (err: unknown) => void;

  constructor(private readonly amqpClient: AmqpClient) {
    this.topologyReady = new Promise<void>((resolve, reject) => {
      this.resolveTopology = resolve;
      this.rejectTopology = reject;
    });
  }

  /**
   * Resolves when the exchange, queues, and bindings are declared on the broker.
   * Consumers must await this before calling consumeWebhooks.
   */
  async waitForTopology(): Promise<void> {
    return this.topologyReady;
  }

  /**
   * Declares the webhook exchange, queues, and bindings on the broker, then sets prefetch.
   * Called automatically when the module initializes.
   */
  async onModuleInit() {
    this.logger.log('Initializing WebhookQueueService...');
    try {
      await this.amqpClient.waitForConnection();
      this.logger.log('AMQP connection ready');
      await this.setupTopology();
      this.logger.log('Topology setup complete');
      this.resolveTopology();
    } catch (err) {
      this.logger.error('Failed to setup topology', err);
      this.rejectTopology(err);
      throw err;
    }
  }

  /**
   * Registers a push-based consumer on the main webhook queue.
   * @param handler - Callback invoked for each delivered message.
   */
  async consumeWebhooks(handler: (msg: ConsumeMessage) => void | Promise<void>): Promise<void> {
    await this.amqpClient.consume(WEBHOOK_QUEUE, handler, { noAck: false });
  }

  /**
   * Publishes a webhook message to the main queue with guaranteed delivery.
   * Waits for the broker's acknowledgement before resolving, preventing silent
   * message loss if the connection drops between publish and broker persistence.
   * @param message - Webhook message to deliver.
   */
  async publishWebhook(message: WebhookMessageDto): Promise<void> {
    await this.amqpClient.publishConfirm(WEBHOOK_EXCHANGE, WEBHOOK_QUEUE, message, { persistent: true });
  }

  /**
   * Moves a message to the retry delay queue and NACKs the original.
   * The broker re-routes the message back to the main queue after `delayMs` milliseconds via TTL + DLX.
   * The NACK is sent only after the broker confirms the copy was persisted, preventing message loss
   * if the process crashes between the publish and the NACK.
   * @param msg - Original AMQP message to NACK.
   * @param message - Updated webhook message payload (with incremented `attemptCount`).
   * @param delayMs - TTL in milliseconds before the message is forwarded back to the main queue.
   */
  async retryMessage(msg: Message, message: WebhookMessageDto, delayMs: number): Promise<void> {
    const retryQueue = this.pickRetryQueue(delayMs);
    await this.amqpClient.publishConfirm('', retryQueue, message, { persistent: true });
    this.amqpClient.nack(msg);
  }

  /**
   * Returns the name of the retry queue whose TTL is the smallest value
   * greater than or equal to `delayMs`. Falls back to the longest queue
   * if `delayMs` exceeds all defined levels.
   */
  private pickRetryQueue(delayMs: number): string {
    const level =
      RETRY_QUEUE_LEVELS.find((l) => delayMs <= l.ttlMs) ?? RETRY_QUEUE_LEVELS[RETRY_QUEUE_LEVELS.length - 1];
    return level.queue;
  }

  /**
   * Publishes a message to the dead-letter queue and ACKs the original.
   * Used for terminal failures: 400 responses and exhausted retry attempts.
   * The ACK is sent only after the broker confirms the copy was persisted, preventing message loss
   * if the process crashes between the publish and the ACK.
   * @param msg - Original AMQP message to ACK.
   * @param message - Webhook message payload to store in the dead-letter queue.
   */
  async deadLetterMessage(msg: Message, message: WebhookMessageDto): Promise<void> {
    await this.amqpClient.publishConfirm('', WEBHOOK_DLX_QUEUE, message, { persistent: true });
    this.amqpClient.ack(msg);
  }

  /**
   * Positively acknowledges a message, signaling successful processing.
   * @param msg - The message to acknowledge.
   */
  ackMessage(msg: Message): void {
    this.amqpClient.ack(msg);
  }

  /**
   * Declares the webhook exchange, queues, and bindings on the broker.
   * Idempotent — safe to call on every reconnect.
   */
  private async setupTopology(): Promise<void> {
    await this.amqpClient.assertExchange(WEBHOOK_EXCHANGE, 'direct', { durable: true });

    const retryQueueAssertions = RETRY_QUEUE_LEVELS.map(({ queue, ttlMs }) =>
      this.amqpClient.assertQueue(queue, {
        durable: true,
        arguments: {
          'x-message-ttl': ttlMs,
          'x-dead-letter-exchange': WEBHOOK_EXCHANGE,
          'x-dead-letter-routing-key': WEBHOOK_QUEUE,
        },
      }),
    );

    await Promise.all([
      this.amqpClient.assertQueue(WEBHOOK_QUEUE, { durable: true }),
      this.amqpClient.assertQueue(WEBHOOK_DLX_QUEUE, { durable: true }),
      ...retryQueueAssertions,
    ]);

    await this.amqpClient.bindQueue(WEBHOOK_QUEUE, WEBHOOK_EXCHANGE, WEBHOOK_QUEUE);
    await this.amqpClient.prefetch(1);
  }
}
