import { Type } from 'class-transformer';
import { IsArray, IsBoolean, IsNumber, IsOptional, IsString, ValidateNested } from 'class-validator';

export class DiscordEmbedFooterDto {
  @IsString()
  text: string;
}

export class DiscordEmbedDto {
  @IsString()
  title: string;

  @IsString()
  description: string;

  @IsOptional()
  @IsNumber()
  color?: number;

  @IsOptional()
  @ValidateNested()
  @Type(() => DiscordEmbedFooterDto)
  footer?: DiscordEmbedFooterDto;
}

export class DiscordWebhookPayloadDto {
  @IsOptional()
  @IsString()
  content?: string;

  @IsOptional()
  @IsBoolean()
  tts?: boolean;

  @IsOptional()
  @IsArray()
  components?: unknown[];

  @IsOptional()
  @ValidateNested({ each: true })
  @Type(() => DiscordEmbedDto)
  embeds?: DiscordEmbedDto[];
}
