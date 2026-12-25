import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer, Kafka, logLevel, Partitioners, Producer } from 'kafkajs';
import { config } from '../config.js';
import { TOPICS } from './events.js';

export interface OutgoingMessage {
  topic: string;
  key: string; // messages with the same key go to the same partition, in order
  value: unknown;
}

/** Thin wrapper around kafkajs: one producer, any number of consumers. */
@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);
  private readonly kafka = new Kafka({
    clientId: config.serviceName,
    brokers: config.kafkaBrokers,
    logLevel: logLevel.WARN,
    // Give up after a few seconds instead of retrying for ~30 s.
    retry: { retries: 3, initialRetryTime: 200, maxRetryTime: 2000 },
  });
  private readonly producer: Producer = this.kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
    allowAutoTopicCreation: false,
  });
  private readonly consumers: Consumer[] = [];

  async onModuleInit() {
    const admin = this.kafka.admin();
    await admin.connect();
    // Create any missing topics (existing ones are left alone).
    const existing = new Set(await admin.listTopics());
    const missing = Object.values(TOPICS).filter(
      (topic) => !existing.has(topic),
    );
    if (missing.length) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: missing.map((topic) => ({
          topic,
          numPartitions: 3,
          replicationFactor: 1,
        })),
      });
    }
    await admin.disconnect();
    await this.producer.connect();
    this.logger.log(`Connected to Kafka at ${config.kafkaBrokers.join(',')}`);
  }

  async onModuleDestroy() {
    await Promise.allSettled(this.consumers.map((c) => c.disconnect()));
    await this.producer.disconnect();
  }

  async publish(messages: OutgoingMessage[]) {
    const byTopic = new Map<string, { key: string; value: string }[]>();
    for (const m of messages) {
      const list = byTopic.get(m.topic) ?? [];
      list.push({ key: m.key, value: JSON.stringify(m.value) });
      byTopic.set(m.topic, list);
    }
    await this.producer.sendBatch({
      acks: -1, // wait until the broker has stored it
      topicMessages: [...byTopic].map(([topic, msgs]) => ({
        topic,
        messages: msgs,
      })),
    });
  }

  /** Consume a topic as part of a consumer group. Offsets are committed after the handler succeeds. */
  async subscribe<T>(
    groupId: string,
    topic: string,
    handler: (event: T) => Promise<void>,
  ) {
    const consumer = this.kafka.consumer({ groupId });
    this.consumers.push(consumer);
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    // Not awaited: joining the consumer group can take a while (for example
    // after a crash, Kafka waits for the old member's session to expire).
    // The HTTP API should not wait for that.
    void consumer
      .run({
        eachMessage: async ({ message, partition }) => {
          const event = JSON.parse(message.value?.toString() ?? 'null') as T;
          try {
            await handler(event);
          } catch (err) {
            // Throwing makes kafkajs retry the same message (at-least-once delivery).
            this.logger.error(
              `Handler failed on ${topic}[${partition}]@${message.offset}: ${(err as Error).message}`,
            );
            throw err;
          }
        },
      })
      .catch((err: Error) =>
        this.logger.error(`Consumer ${groupId} stopped: ${err.message}`),
      );
    this.logger.log(`Consuming ${topic} as group "${groupId}"`);
  }
}
