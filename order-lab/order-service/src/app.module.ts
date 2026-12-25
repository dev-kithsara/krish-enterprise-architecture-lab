import { Module } from '@nestjs/common';
import { DbService } from './db/db.service.js';
import { FxClient } from './fx/fx.client.js';
import { KafkaService } from './messaging/kafka.service.js';
import { OrdersController } from './orders/orders.controller.js';
import { OrdersService } from './orders/orders.service.js';
import { OutboxController } from './outbox/outbox.controller.js';
import { OutboxRelay } from './outbox/outbox.relay.js';

// STAGE 4: adds the outbox relay and GET /outbox/stats.
@Module({
  controllers: [OrdersController, OutboxController],
  providers: [DbService, FxClient, KafkaService, OrdersService, OutboxRelay],
})
export class AppModule {}
