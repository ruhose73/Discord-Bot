import { Controller, Get, HttpStatus, Res } from '@nestjs/common';
import type { Response } from 'express';
import { GracefulShutdownService } from './shutdown.service';

@Controller('health')
export class HealthController {
  constructor(private readonly gracefulShutdownService: GracefulShutdownService) {}

  /**
   * Healthckeck
   */
  @Get()
  async getHealth(@Res() res: Response) {
    if (this.gracefulShutdownService.isShutdownInProgress()) {
      res.status(HttpStatus.SERVICE_UNAVAILABLE).send('Shutting down');
    } else {
      res.status(HttpStatus.OK).send('OK');
    }
  }
}
