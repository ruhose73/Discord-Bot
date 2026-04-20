import * as dotenv from 'dotenv';

dotenv.config();

const DEFAULT_SEND_INTERVAL_MS = 500;
const DEFAULT_RETRY_DELAY_MS = 5000;
const DEFAULT_MAX_ATTEMPTS = 5;

export const WEBHOOK_CONFIG = 'WEBHOOK_CONFIG';

export interface WebhookConfig {
  sendIntervalMs: number;
  defaultRetryDelayMs: number;
  maxAttempts: number;
  webhookUrl: string;
}

export const webhookConfig: WebhookConfig = {
  sendIntervalMs: parseInt(process.env.WEBHOOK_SEND_INTERVAL_MS!, 10) || DEFAULT_SEND_INTERVAL_MS,
  defaultRetryDelayMs: parseInt(process.env.WEBHOOK_DEFAULT_RETRY_DELAY_MS!, 10) || DEFAULT_RETRY_DELAY_MS,
  maxAttempts: parseInt(process.env.WEBHOOK_MAX_ATTEMPTS!, 10) || DEFAULT_MAX_ATTEMPTS,
  webhookUrl: process.env.DISCORD_WEBHOOK_URL ?? 'https://discord.com/api/webhooks/000000000000000000/test-token',
};
