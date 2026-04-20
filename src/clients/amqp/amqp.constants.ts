export const AMQP_CONFIG = 'AMQP_CONFIG';

export const WEBHOOK_EXCHANGE = 'webhook.exchange';

export const WEBHOOK_QUEUE = 'webhook.queue';
export const WEBHOOK_DLX_QUEUE = 'webhook.dlx';

/** Retry queues with fixed TTLs. Messages are routed back to the main queue after the TTL expires. */
export const WEBHOOK_RETRY_2S_QUEUE = 'webhook.retry.2s';
export const WEBHOOK_RETRY_10S_QUEUE = 'webhook.retry.10s';
export const WEBHOOK_RETRY_30S_QUEUE = 'webhook.retry.30s';

export const RETRY_QUEUE_LEVELS = [
  { queue: WEBHOOK_RETRY_2S_QUEUE, ttlMs: 2_000 },
  { queue: WEBHOOK_RETRY_10S_QUEUE, ttlMs: 10_000 },
  { queue: WEBHOOK_RETRY_30S_QUEUE, ttlMs: 30_000 },
] as const;
