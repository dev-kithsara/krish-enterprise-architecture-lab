import { Controller, Get } from '@nestjs/common';
import { OutboxRelay } from './outbox.relay.js';

@Controller('outbox')
export class OutboxController {
  constructor(private readonly relay: OutboxRelay) {}

  // GET /outbox/stats  ->  { waiting, published }
  @Get('stats')
  stats() {
    return this.relay.stats();
  }
}
