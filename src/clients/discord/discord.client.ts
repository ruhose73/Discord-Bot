import { HttpStatus, Injectable, Logger } from '@nestjs/common';

import { DiscordWebhookPayloadDto } from './dto/discord-webhook-payload.dto';
import { DiscordWebhookResultDto } from './dto/discord-webhook-result.dto';

const REQUEST_TIMEOUT_MS = 5000;

@Injectable()
export class DiscordClient {
  private readonly logger = new Logger(DiscordClient.name);

  /**
   * Sends a POST request to a Discord webhook URL with the given payload.
   * Never throws — fetch errors and non-2xx responses are captured in the result object.
   * Aborts the request after {@link REQUEST_TIMEOUT_MS} ms if no response is received.
   * @param webhookUrl - Full Discord webhook URL including token.
   * @param payload - Typed webhook body conforming to Discord's execute-webhook schema.
   * @returns Resolved result containing the HTTP status and Discord rate-limit headers.
   *          `status` is `0` when the request was aborted or a network error occurred.
   */
  async send(webhookUrl: string, payload: DiscordWebhookPayloadDto): Promise<DiscordWebhookResultDto> {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

    try {
      const response = await fetch(webhookUrl, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal: controller.signal,
      });

      const rateLimitRemainingHeader = response.headers.get('X-RateLimit-Remaining');
      const rateLimitResetHeader = response.headers.get('X-RateLimit-Reset');
      const rateLimitResetAfterHeader = response.headers.get('X-RateLimit-Reset-After');
      const rateLimitBucketHeader = response.headers.get('X-RateLimit-Bucket');
      const rateLimitGlobalHeader = response.headers.get('X-RateLimit-Global');

      let retryAfter: number | null = null;
      const body = (await response.json().catch(() => null)) as unknown;

      if (response.status === HttpStatus.TOO_MANY_REQUESTS) {
        retryAfter = (body as { retry_after?: number } | null)?.retry_after ?? null;
      }

      this.logger.debug(
        `Discord response: status=${response.status} remaining=${rateLimitRemainingHeader} reset=${rateLimitResetHeader} reset-after=${rateLimitResetAfterHeader} bucket=${rateLimitBucketHeader} global=${rateLimitGlobalHeader} body=${JSON.stringify(body)}`,
      );

      return {
        status: response.status,
        retryAfter,
        rateLimitRemaining: rateLimitRemainingHeader !== null ? Number(rateLimitRemainingHeader) : null,
        rateLimitReset: rateLimitResetHeader !== null ? Number(rateLimitResetHeader) : null,
      };
    } catch (err) {
      this.logger.error('Discord webhook request failed', (err as Error).message, DiscordClient.name);

      return {
        status: 0,
        retryAfter: null,
        rateLimitRemaining: null,
        rateLimitReset: null,
      };
    } finally {
      clearTimeout(timeoutId);
    }
  }
}
