import { Module } from '@nestjs/common';
import { DbService } from './db/db.service.js';
import { KafkaService } from './messaging/kafka.service.js';
import { StockConsumer } from './stock/stock.consumer.js';
import { StockController } from './stock/stock.controller.js';
import { StockService } from './stock/stock.service.js';

// STAGE 3: adds KafkaService and StockConsumer. The HTTP endpoints stay for
// GET /stock and POST /stock/reset.
@Module({
  controllers: [StockController],
  providers: [DbService, KafkaService, StockService, StockConsumer],
})
export class AppModule {}
