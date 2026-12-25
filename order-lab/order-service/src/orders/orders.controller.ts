import {
  Body,
  Controller,
  Get,
  HttpCode,
  Param,
  ParseUUIDPipe,
  Post,
  Query,
} from '@nestjs/common';
import { OrdersService } from './orders.service.js';
import type { PlaceOrderInput } from './orders.service.js';

@Controller('orders')
export class OrdersController {
  constructor(private readonly orders: OrdersService) {}

  // STAGE 3: 202 Accepted. We have the order, but it is not finished yet.
  // The client polls GET /orders/:id to see CONFIRMED or REJECTED.
  @Post()
  @HttpCode(202)
  place(@Body() body: PlaceOrderInput) {
    return this.orders.placeOrder(body);
  }

  @Get()
  list(@Query('limit') limit?: string) {
    return this.orders.list(Number(limit ?? 20));
  }

  @Get(':id')
  get(@Param('id', new ParseUUIDPipe()) id: string) {
    return this.orders.get(id);
  }
}
