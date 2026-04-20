import { Module } from '@nestjs/common';

import { WebhookModule } from '../webhook/webhook.module';
import { WebhookProducerService } from './webhook-producer.service';

@Module({
  imports: [WebhookModule],
  providers: [WebhookProducerService],
})
export class WebhookProducerModule {}
