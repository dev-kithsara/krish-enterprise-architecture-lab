import {
  BadRequestException,
  Injectable,
  Logger,
  NotFoundException,
  OnApplicationBootstrap,
} from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { DbService } from '../db/db.service.js';
import { FxClient } from '../fx/fx.client.js';
import { KafkaService } from '../messaging/kafka.service.js';
import { InventoryResult, OrderPlaced, TOPICS } from '../messaging/events.js';
import { CATALOG } from './catalog.js';

export interface PlaceOrderInput {
  sku: string;
  quantity: number;
  currency?: string;
}

/** Measures how long one step takes, so the response can show where time went. */
async function timed<T>(fn: () => Promise<T>): Promise<[T, number]> {
  const start = performance.now();
  const result = await fn();
  return [result, Math.round(performance.now() - start)];
}

export function validate(input: PlaceOrderInput) {
  const sku = String(input?.sku ?? '').toUpperCase();
  const quantity = Number(input?.quantity);
  const currency = String(input?.currency ?? 'LKR').toUpperCase();
  const product = CATALOG[sku];

  if (!product)
    throw new BadRequestException(
      `Unknown sku. Try one of: ${Object.keys(CATALOG).join(', ')}`,
    );
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > 100) {
    throw new BadRequestException(
      'quantity must be a whole number from 1 to 100',
    );
  }
  return { sku, quantity, currency, product };
}

/**
 * STAGE 3: event-driven.
 *
 *   client -> order-service -> FX (cached)
 *                           -> Postgres: save order as PENDING
 *                           -> Kafka: publish OrderPlaced
 *                           <- 202 Accepted          (inventory not involved yet)
 *
 *   inventory-service consumes OrderPlaced, reserves stock, publishes the result.
 *   order-service consumes the result and marks the order CONFIRMED / REJECTED.
 *
 * KNOWN BUG (on purpose): saving to Postgres and publishing to Kafka are two
 * separate writes. If Kafka is down after the INSERT, the order stays PENDING
 * forever. Stage 4 fixes this with the outbox pattern.
 */
@Injectable()
export class OrdersService implements OnApplicationBootstrap {
  private readonly logger = new Logger(OrdersService.name);

  constructor(
    private readonly db: DbService,
    private readonly fx: FxClient,
    private readonly kafka: KafkaService,
  ) {}

  async onApplicationBootstrap() {
    await this.kafka.subscribe<InventoryResult>(
      'order-service',
      TOPICS.inventoryResults,
      (e) => this.onInventoryResult(e),
    );
  }

  async placeOrder(input: PlaceOrderInput) {
    const started = performance.now();
    const { sku, quantity, currency, product } = validate(input);
    const id = randomUUID();

    const [fx, fxMs] = await timed(() => this.fx.getRate('USD', currency));
    const total = Number((product.priceUsd * quantity * fx.rate).toFixed(2));

    // Write 1: the database
    const [order, dbMs] = await timed(() =>
      this.db
        .query(
          `INSERT INTO orders (id, sku, quantity, currency, unit_price_usd, fx_rate, total, status)
           VALUES ($1,$2,$3,$4,$5,$6,$7,'PENDING') RETURNING *`,
          [id, sku, quantity, currency, product.priceUsd, fx.rate, total],
        )
        .then((r) => r.rows[0]),
    );

    // Write 2: Kafka. If this fails, write 1 has already happened. (The dual-write problem.)
    const event: OrderPlaced = {
      eventId: randomUUID(),
      type: 'OrderPlaced',
      occurredAt: new Date().toISOString(),
      orderId: id,
      sku,
      quantity,
    };
    const [, publishMs] = await timed(() =>
      this.kafka.publish([
        { topic: TOPICS.ordersPlaced, key: id, value: event },
      ]),
    );

    return {
      order,
      fx: { rate: fx.rate, asOf: fx.asOf, source: fx.source },
      timings: {
        fxMs,
        dbMs,
        publishMs,
        totalMs: Math.round(performance.now() - started),
      },
      next: `GET /orders/${id}`,
    };
  }

  /** Called for every message on inventory.results. Safe to run twice for the same order. */
  private async onInventoryResult(event: InventoryResult) {
    const status = event.type === 'StockReserved' ? 'CONFIRMED' : 'REJECTED';
    const { rowCount } = await this.db.query(
      `UPDATE orders SET status = $2, reason = $3, updated_at = now()
       WHERE id = $1 AND status = 'PENDING'`,
      [event.orderId, status, event.reason ?? null],
    );
    if (rowCount) this.logger.log(`Order ${event.orderId} -> ${status}`);
  }

  async get(id: string) {
    const { rows } = await this.db.query('SELECT * FROM orders WHERE id = $1', [
      id,
    ]);
    if (!rows[0]) throw new NotFoundException('Order not found');
    return rows[0];
  }

  async list(limit: number) {
    const safeLimit = Math.min(
      Math.max(Number.isFinite(limit) ? limit : 20, 1),
      100,
    );
    const { rows } = await this.db.query(
      'SELECT * FROM orders ORDER BY created_at DESC LIMIT $1',
      [safeLimit],
    );
    return rows;
  }
}
