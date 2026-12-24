import {
  Injectable,
  Logger,
  OnModuleDestroy,
  ServiceUnavailableException,
} from '@nestjs/common';
import { Redis } from 'ioredis';
import { config } from '../config.js';

export interface FxQuote {
  rate: number;
  asOf: string; // which minute the rate belongs to
  source: 'api' | 'cache' | 'none';
}

/**
 * STAGE 2: cache-aside with Redis.
 *
 *   1. look in Redis            -> hit:  return it (no network call to AWS)
 *   2. miss: call the FX API    -> store in Redis with a TTL, then return it
 *
 * The cache is an optimisation, not a dependency: if Redis is down we log it
 * and call the API directly. Orders keep working, just slower.
 */
@Injectable()
export class FxClient implements OnModuleDestroy {
  private readonly logger = new Logger(FxClient.name);

  private readonly redis = new Redis(config.redisUrl, {
    // Fail fast instead of queueing commands while Redis is unreachable.
    enableOfflineQueue: false,
    maxRetriesPerRequest: 1,
    connectTimeout: 1000,
  });

  constructor() {
    this.redis.on('error', (err) => this.logger.warn(`Redis: ${err.message}`));
  }

  async onModuleDestroy() {
    this.redis.disconnect();
  }

  async getRate(base: string, quote: string): Promise<FxQuote> {
    if (base === quote)
      return { rate: 1, asOf: new Date().toISOString(), source: 'none' };
    const key = `fx:${base}-${quote}`;

    // 1. Cache lookup
    try {
      const cached = await this.redis.get(key);
      if (cached)
        return {
          ...(JSON.parse(cached) as Omit<FxQuote, 'source'>),
          source: 'cache',
        };
    } catch {
      // Redis down: fall through to the API.
    }

    // 2. Cache miss: call the API
    const fresh = await this.fetchFromApi(base, quote);

    // 3. Store for next time. Don't fail the order if this write fails.
    try {
      await this.redis.set(
        key,
        JSON.stringify({ rate: fresh.rate, asOf: fresh.asOf }),
        'EX',
        config.fxCacheTtlSeconds,
      );
    } catch {
      // ignore
    }
    return fresh;
  }

  private async fetchFromApi(base: string, quote: string): Promise<FxQuote> {
    let res: Response;
    try {
      res = await fetch(`${config.fxApiUrl}/rates/${base}-${quote}`, {
        signal: AbortSignal.timeout(3000),
      });
    } catch {
      throw new ServiceUnavailableException('FX service unreachable');
    }
    if (res.status === 404)
      throw new ServiceUnavailableException(`Currency ${quote} not supported`);
    if (!res.ok)
      throw new ServiceUnavailableException(
        `FX service returned ${res.status}`,
      );

    const body = (await res.json()) as { rate: number; asOf: string };
    return { rate: body.rate, asOf: body.asOf, source: 'api' };
  }
}
