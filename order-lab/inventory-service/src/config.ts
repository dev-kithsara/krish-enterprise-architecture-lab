// All settings in one place. Defaults match docker-compose.yml.
export const config = {
  serviceName: 'inventory-service',
  port: Number(process.env.PORT ?? 3001),
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgres://lab:lab@localhost:5432/inventory',
  // Pretend each reservation does real work (warehouse system, locks, ...).
  latencyMs: Number(process.env.INVENTORY_LATENCY_MS ?? 200),

  // STAGE 3: events
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
};
