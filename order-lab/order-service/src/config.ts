// All settings in one place. Defaults match docker-compose.yml.
export const config = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgres://lab:lab@localhost:5432/orders',
  inventoryUrl: process.env.INVENTORY_URL ?? 'http://localhost:3001',
  // The FX rate service on AWS (or http://localhost:4000 if you run it locally).
  fxApiUrl: (process.env.FX_API_URL ?? 'http://localhost:4000').replace(
    /\/+$/,
    '',
  ),

  // STAGE 2: cache
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
  // How long a cached rate may be used. Longer = faster and cheaper, but staler.
  fxCacheTtlSeconds: Number(process.env.FX_CACHE_TTL_SECONDS ?? 30),
};
