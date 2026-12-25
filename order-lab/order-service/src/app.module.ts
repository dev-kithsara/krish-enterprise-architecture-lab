import { Module } from '@nestjs/common';
import { DbService } from './db/db.service.js';
import { FxClient } from './fx/fx.client.js';
import { KafkaService } from './messaging/kafka.service.js';
import { OrdersController } from './orders/orders.controller.js';
import { OrdersService } from './orders/orders.service.js';

// STAGE 3: InventoryClient (HTTP) is replaced by KafkaService (events).
@Module({
  controllers: [OrdersController],
  providers: [DbService, FxClient, KafkaService, OrdersService],
})
export class AppModule {}
