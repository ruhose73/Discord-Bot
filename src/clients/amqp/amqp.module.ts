import { Module } from '@nestjs/common';

import { amqpConfig } from 'src/config/amqp.config';

import { AMQP_CONFIG } from './amqp.constants';
import { AmqpClient } from './amqp.client';

@Module({
  providers: [
    {
      provide: AMQP_CONFIG,
      useValue: amqpConfig,
    },
    AmqpClient,
  ],
  exports: [AmqpClient],
})
export class AmqpModule {}
