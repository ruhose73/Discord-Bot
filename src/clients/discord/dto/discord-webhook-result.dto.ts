export class DiscordWebhookResultDto {
  status: number;
  retryAfter: number | null;
  rateLimitRemaining: number | null;
  rateLimitReset: number | null;
}
