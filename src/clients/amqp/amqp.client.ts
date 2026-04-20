import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import * as amqplib from 'amqplib';

import type { AmqpConfig } from 'src/config/amqp.config';

import { AMQP_CONFIG } from './amqp.constants';

@Injectable()
export class AmqpClient implements OnModuleInit, BeforeApplicationShutdown, OnModuleDestroy {
  private readonly logger = new Logger(AmqpClient.name);
  private connection: amqplib.ChannelModel | null = null;
  private channel: amqplib.Channel | null = null;
  private confirmChannel: amqplib.ConfirmChannel | null = null;
  private reconnectAttempts = 0;
  private isShuttingDown = false;
  private readonly connectionReady: Promise<void>;
  private resolveConnectionReady!: () => void;
  private rejectConnectionReady!: (err: unknown) => void;

  constructor(@Inject(AMQP_CONFIG) private readonly config: AmqpConfig) {
    this.connectionReady = new Promise<void>((resolve, reject) => {
      this.resolveConnectionReady = resolve;
      this.rejectConnectionReady = reject;
    });
  }

  /**
   * Resolves when the AMQP connection and channel are ready.
   * Other services should await this before using AMQP operations.
   */
  async waitForConnection(): Promise<void> {
    return await this.connectionReady;
  }

  /**
   * Initializes the AMQP connection and channel on module startup.
   * Retries with linear back-off if RabbitMQ is not yet available
   * (e.g. docker-compose startup race). Throws only after all attempts
   * are exhausted so that the process restarts rather than hanging.
   */
  async onModuleInit(): Promise<void> {
    for (let attempt = 1; attempt <= this.config.maxReconnectAttempts + 1; attempt++) {
      try {
        await this.connect();
        this.resolveConnectionReady();
        return;
      } catch (err) {
        if (attempt > this.config.maxReconnectAttempts) {
          this.logger.error(`AMQP failed after ${this.config.maxReconnectAttempts} attempts, giving up`);
          this.rejectConnectionReady(err);
          throw err;
        }
        const delay = attempt * this.config.reconnectDelay;
        this.logger.warn(
          `AMQP connection failed (attempt ${attempt}/${this.config.maxReconnectAttempts}), retry in ${delay}ms`,
        );
        await new Promise<void>((resolve) => setTimeout(resolve, delay));
      }
    }
  }

  /**
   * Gracefully flushes in-flight messages and closes the channel and connection
   * before the process exits on SIGTERM, SIGINT, or similar OS signals.
   * Sets `isShuttingDown` to prevent the `close`-event handler from triggering reconnect.
   * @param _signal - OS signal that triggered the shutdown.
   */
  async beforeApplicationShutdown(_signal: string): Promise<void> {
    this.isShuttingDown = true;
    await this.disconnect();
  }

  /**
   * Fallback teardown invoked by NestJS when the module is destroyed
   * without a preceding OS signal (e.g. in tests or manual `app.close()`).
   * Guards against double-close if `beforeApplicationShutdown` already ran.
   */
  async onModuleDestroy(): Promise<void> {
    if (this.channel || this.confirmChannel || this.connection) {
      this.isShuttingDown = true;
      await this.disconnect();
    }
  }

  /**
   * Establishes a connection and channel to RabbitMQ.
   * Resets the reconnect counter on success and wires up error/close listeners.
   */
  private async connect(): Promise<void> {
    this.connection = await amqplib.connect(this.config);

    this.channel = await this.connection.createChannel();
    this.confirmChannel = await this.connection.createConfirmChannel();
    this.reconnectAttempts = 0;

    this.logger.log('AMQP connected');

    this.connection.on('error', (err: Error) => {
      this.logger.error('AMQP connection error', err.stack);
    });

    this.connection.on('close', () => {
      if (!this.isShuttingDown) {
        this.logger.warn('AMQP connection closed unexpectedly, scheduling reconnect');
        void this.scheduleReconnect();
      }
    });
  }

  /**
   * Schedules a reconnection attempt with linear back-off based on the current attempt number.
   * Stops retrying after reaching `maxReconnectAttempts`.
   */
  private async scheduleReconnect(): Promise<void> {
    if (this.reconnectAttempts >= this.config.maxReconnectAttempts) {
      this.logger.error(`AMQP max reconnect attempts (${this.config.maxReconnectAttempts}) reached`);
      return;
    }

    this.reconnectAttempts++;
    const delay = this.reconnectAttempts * this.config.reconnectDelay;
    const attempt = `${this.reconnectAttempts}/${this.config.maxReconnectAttempts}`;
    this.logger.log(`AMQP reconnect attempt ${attempt} in ${delay}ms`);

    await new Promise<void>((resolve) => setTimeout(resolve, delay));

    try {
      await this.connect();
    } catch (err) {
      this.logger.error('AMQP reconnect failed', (err as Error).stack);
      await this.scheduleReconnect();
    }
  }

  /**
   * Closes the active channel and connection, then nulls both references
   * to guard against double-close on subsequent calls.
   * Channel is closed first so the broker receives and persists any buffered
   * messages before the TCP connection is torn down.
   */
  private async disconnect(): Promise<void> {
    try {
      await this.channel?.close();
      this.channel = null;

      await this.confirmChannel?.close();
      this.confirmChannel = null;

      await this.connection?.close();
      this.connection = null;
    } catch (err) {
      this.logger.error('AMQP disconnect error', (err as Error).stack);
    }
  }

  /**
   * Returns the active channel or throws if no connection has been established yet.
   */
  private getChannel(): amqplib.Channel {
    if (!this.channel) {
      throw new Error('AMQP channel is not available');
    }
    return this.channel;
  }

  /**
   * Returns the active confirm channel or throws if no connection has been established yet.
   */
  private getConfirmChannel(): amqplib.ConfirmChannel {
    if (!this.confirmChannel) {
      throw new Error('AMQP confirm channel is not available');
    }
    return this.confirmChannel;
  }

  /**
   * Declares an exchange on the broker, creating it if it does not already exist.
   * @param exchange - Exchange name.
   * @param type - Exchange type: direct, topic, fanout, or headers.
   * @param options - Optional exchange declaration options.
   */
  async assertExchange(exchange: string, type: string, options?: amqplib.Options.AssertExchange): Promise<void> {
    await this.getChannel().assertExchange(exchange, type, options);
  }

  /**
   * Declares a queue on the broker, creating it if it does not already exist.
   * @param queue - Queue name; pass an empty string for a server-generated name.
   * @param options - Optional queue declaration options.
   */
  async assertQueue(queue: string, options?: amqplib.Options.AssertQueue): Promise<amqplib.Replies.AssertQueue> {
    return this.getChannel().assertQueue(queue, options);
  }

  /**
   * Binds a queue to an exchange so that messages matching the routing key are delivered to it.
   * @param queue - Queue name to bind.
   * @param exchange - Exchange name to bind to.
   * @param routingKey - Routing key pattern used to match published messages.
   */
  async bindQueue(queue: string, exchange: string, routingKey: string): Promise<void> {
    await this.getChannel().bindQueue(queue, exchange, routingKey);
  }

  /**
   * Sets the maximum number of unacknowledged messages the broker delivers to this channel at once.
   * Call before starting consumers; `1` enforces one-at-a-time processing.
   * @param count - Prefetch count; `0` means unlimited.
   */
  async prefetch(count: number): Promise<void> {
    await this.getChannel().prefetch(count);
  }

  /**
   * Publishes a message and waits for the broker's acknowledgement before resolving.
   * Guarantees the message was persisted by the broker —
   * safe to ack/nack the source message only after this resolves.
   * @param exchange - Exchange name; pass empty string for direct-to-queue.
   * @param routingKey - Routing key used by the exchange to route the message.
   * @param message - Message payload; JSON-serialized before sending.
   * @param options - Optional publish options such as persistent or expiration.
   */
  publishConfirm(
    exchange: string,
    routingKey: string,
    message: unknown,
    options?: amqplib.Options.Publish,
  ): Promise<void> {
    const buffer = Buffer.from(JSON.stringify(message));
    return new Promise<void>((resolve, reject) => {
      this.getConfirmChannel().publish(exchange, routingKey, buffer, options, (err) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }

  /**
   * Registers a push-based consumer on a queue.
   * Returns the consumer tag that can be used to cancel the subscription.
   * @param queue - Queue name to consume from.
   * @param handler - Callback invoked for each delivered message; null deliveries are silently skipped.
   * @param options - Optional consume options such as noAck or exclusive.
   */
  async consume(
    queue: string,
    handler: (msg: amqplib.ConsumeMessage) => void | Promise<void>,
    options?: amqplib.Options.Consume,
  ): Promise<string> {
    const { consumerTag } = await this.getChannel().consume(
      queue,
      (msg) => {
        if (msg) {
          void handler(msg);
        }
      },
      options,
    );
    return consumerTag;
  }

  /**
   * Positively acknowledges a message, signaling successful processing.
   * @param msg - The message to acknowledge.
   */
  ack(msg: amqplib.Message): void {
    this.getChannel().ack(msg);
  }

  /**
   * Negatively acknowledges a message, optionally re-queuing it for retry.
   * @param msg - The message to reject.
   * @param requeue - When true the message is placed back in the queue; defaults to false.
   */
  nack(msg: amqplib.Message, requeue = false): void {
    this.getChannel().nack(msg, false, requeue);
  }
}
