import { plainToInstance } from 'class-transformer';
import { IsIn, IsInt, IsOptional, IsString, IsUrl, Max, Min, validateSync } from 'class-validator';

class EnvironmentVariables {
  @IsInt()
  @Min(0)
  @Max(65535)
  declare PORT: number;

  // AMQP
  @IsOptional()
  @IsIn(['amqp', 'amqps'])
  declare AMQP_PROTOCOL: string;

  @IsOptional()
  @IsString()
  declare AMQP_HOST: string;

  @IsInt()
  @Min(1)
  @Max(65535)
  declare AMQP_PORT: number;

  @IsOptional()
  @IsString()
  declare AMQP_USERNAME: string;

  @IsOptional()
  @IsString()
  declare AMQP_PASSWORD: string;

  @IsOptional()
  @IsString()
  declare AMQP_VHOST: string;

  @IsOptional()
  @IsInt()
  @Min(1)
  declare AMQP_HEARTBEAT: number;

  @IsOptional()
  @IsInt()
  @Min(0)
  declare AMQP_RECONNECT_DELAY: number;

  @IsOptional()
  @IsInt()
  @Min(1)
  declare AMQP_MAX_RECONNECT_ATTEMPTS: number;

  // Webhook
  @IsOptional()
  @IsUrl()
  declare DISCORD_WEBHOOK_URL: string;

  @IsOptional()
  @IsInt()
  @Min(1)
  declare WEBHOOK_SEND_INTERVAL_MS: number;

  @IsOptional()
  @IsInt()
  @Min(1)
  declare WEBHOOK_DEFAULT_RETRY_DELAY_MS: number;

  @IsOptional()
  @IsInt()
  @Min(1)
  declare WEBHOOK_MAX_ATTEMPTS: number;
}

/**
 * Validate environment variables
 */
export const envValidate = (config: Record<string, unknown>) => {
  const validatedConfig = plainToInstance(EnvironmentVariables, config, { enableImplicitConversion: true });
  const errors = validateSync(validatedConfig, { skipMissingProperties: false });

  if (errors.length > 0) {
    throw new Error(errors.toString());
  }
  return validatedConfig;
};
