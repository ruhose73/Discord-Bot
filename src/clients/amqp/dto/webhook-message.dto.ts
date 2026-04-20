import { Type } from 'class-transformer';
import { IsInt, IsUrl, Min, ValidateNested } from 'class-validator';

import { DiscordWebhookPayloadDto } from 'src/clients/discord/dto/discord-webhook-payload.dto';

export class WebhookMessageDto {
  @IsUrl()
  webhookUrl: string;

  @ValidateNested()
  @Type(() => DiscordWebhookPayloadDto)
  payload: DiscordWebhookPayloadDto;

  @IsInt()
  @Min(0)
  attemptCount: number;

  @IsInt()
  @Min(1)
  maxAttempts: number;
}
