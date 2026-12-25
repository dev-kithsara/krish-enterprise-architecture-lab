// All settings in one place. Defaults match docker-compose.yml.
export const config = {
  serviceName: 'order-service',
  port: Number(process.env.PORT ?? 3000),
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgres://lab:lab@localhost:5432/orders',
  // The FX rate service on AWS (or http://localhost:4000 if you run it locally).
  fxApiUrl: (process.env.FX_API_URL ?? 'http://localhost:4000').replace(
    /\/+$/,
    '',
  ),

  // STAGE 2: cache
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
  // How long a cached rate may be used. Longer = faster and cheaper, but staler.
  fxCacheTtlSeconds: Number(process.env.FX_CACHE_TTL_SECONDS ?? 30),

  // STAGE 3: events. Inventory is no longer called over HTTP.
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
};
