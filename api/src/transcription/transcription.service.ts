import {
  Injectable,
  OnModuleInit,
  OnModuleDestroy,
  Inject,
  Logger,
} from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { ConfigService } from '@nestjs/config';
import { PubSub } from 'graphql-subscriptions';
import Redis from 'ioredis';

import { TranscriptionSegment } from './transcription.entity';
import { TranscriptSegment } from './transcription.model';
import {
  REDIS_CLIENT,
  REDIS_SUBSCRIBER_CLIENT,
  STREAM_KEY_PREFIX,
  CONSUMER_GROUP,
  PUBSUB_CHANNEL_PREFIX,
  GRAPHQL_PUBSUB_TRIGGER,
} from '../redis/redis.constants';

// Shared in-process PubSub — all GraphQL subscriptions on this
// instance resolve from here after Redis Pub/Sub delivers the event
export const pubSub = new PubSub();

@Injectable()
export class TranscriptionService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(TranscriptionService.name);
  private readonly consumerName: string;
  private isConsuming = false;

  constructor(
    @Inject(REDIS_CLIENT)
    private readonly redis: Redis,

    @Inject(REDIS_SUBSCRIBER_CLIENT)
    private readonly redisSub: Redis,

    @InjectRepository(TranscriptionSegment)
    private readonly segmentRepo: Repository<TranscriptionSegment>,

    private readonly config: ConfigService,
  ) {
    // Each Nest.js instance needs a unique consumer name within the group
    // In production: use hostname or pod name
    this.consumerName = config.get<string>('REDIS_CONSUMER_NAME', 'nestjs-1');
  }

  // ── Lifecycle ─────────────────────────────────────────────────────────────

  async onModuleInit() {
    await this.subscribeToRedisPubSub();
    this.startStreamConsumer();
  }

  onModuleDestroy() {
    this.isConsuming = false;
  }

  // ── Redis Pub/Sub Subscriber ───────────────────────────────────────────────
  // All 20 Nest.js instances subscribe to the wildcard pattern.
  // When any instance consumes a stream message and publishes to Pub/Sub,
  // ALL instances receive it and push to their own WebSocket clients.

  private async subscribeToRedisPubSub() {
    const pattern = `${PUBSUB_CHANNEL_PREFIX}*`;

    // psubscribe = pattern subscribe (wildcard)
    await this.redisSub.psubscribe(pattern);

    this.redisSub.on('pmessage', (_pattern, channel, message) => {
      try {
        const roomId = channel.replace(PUBSUB_CHANNEL_PREFIX, '');
        const segment: TranscriptSegment = JSON.parse(message);

        this.logger.log(`📡 pub/sub received for room ${roomId}: "${segment.text}"`);

        // Publish to in-process GraphQL PubSub → pushes to WS clients on THIS instance
        pubSub.publish(GRAPHQL_PUBSUB_TRIGGER, {
          transcriptAdded: segment,
          roomId,
        });
      } catch (err) {
        this.logger.error('Failed to process pub/sub message', err);
      }
    });

    this.logger.log(`✅ subscribed to Redis Pub/Sub pattern: ${pattern}`);
  }

  // ── Redis Stream Consumer ─────────────────────────────────────────────────
  // Runs as a continuous async loop.
  // Only ONE instance in the consumer group claims each message (Redis guarantees this).
  // That instance then:
  //   1. Persists to Postgres
  //   2. Publishes to Redis Pub/Sub (so ALL instances fan-out to their WS clients)
  //   3. ACKs the message

  private startStreamConsumer() {
    this.isConsuming = true;

    // Fire-and-forget — the loop runs for the lifetime of the service
    this.consumeLoop().catch((err) => {
      this.logger.error('Stream consumer loop crashed', err);
    });

    this.logger.log(
      `✅ Redis Stream consumer started (group=${CONSUMER_GROUP}, consumer=${this.consumerName})`,
    );
  }

  private async consumeLoop() {
    // We use a wildcard key pattern approach:
    // Instead of a fixed stream key, we track all known room streams.
    // The Go bot creates streams dynamically per room, so we use SCAN
    // to discover them, then read from all active ones.

    while (this.isConsuming) {
      try {
        // Discover all active transcription streams
        const streamKeys = await this.discoverStreams();

        if (streamKeys.length === 0) {
          // No active rooms — wait before scanning again
          await sleep(2000);
          continue;
        }

        // Ensure consumer groups exist on all discovered streams
        await this.ensureConsumerGroups(streamKeys);

        // XREADGROUP across all known streams simultaneously
        // COUNT 10 = process up to 10 messages per batch
        // BLOCK 2000 = wait up to 2s for new messages before looping
        const results = await this.redis.xreadgroup(
          'GROUP', CONSUMER_GROUP, this.consumerName,
          'COUNT', '10',
          'BLOCK', '2000',
          'STREAMS',
          ...streamKeys,
          // '>' means: give me only new, undelivered messages
          ...streamKeys.map(() => '>'),
        ) as Array<[string, Array<[string, string[]]>]> | null;

        if (!results) {
          // Timeout — no new messages, loop again
          continue;
        }

        for (const [streamKey, messages] of results) {
          for (const [messageId, fields] of messages) {
            const payload = parseStreamFields(fields);

            await this.processSegment(streamKey, messageId, payload);
          }
        }
      } catch (err) {
        if (this.isConsuming) {
          this.logger.error('Error in consume loop', err);
          await sleep(1000); // back off before retrying
        }
      }
    }
  }

  // ── Process one segment ───────────────────────────────────────────────────

  private async processSegment(
    streamKey: string,
    messageId: string,
    payload: StreamPayload,
  ) {
    this.logger.log(
      `📥 processing segment | room=${payload.roomId} speaker=${payload.speakerId} text="${payload.text}"`,
    );

    try {
      // 1. Persist to Postgres
      const saved = await this.persistSegment(payload);

      // 2. Build the GraphQL-shaped object
      const segment: TranscriptSegment = {
        id: saved.id,
        roomId: saved.roomId,
        speakerId: saved.speakerId,
        text: saved.text,
        startedAt: saved.startedAt.toISOString(),
        endedAt: saved.endedAt.toISOString(),
      };

      // 3. Publish to Redis Pub/Sub → fans out to all 20 Nest.js instances
      await this.redis.publish(
        `${PUBSUB_CHANNEL_PREFIX}${payload.roomId}`,
        JSON.stringify(segment),
      );

      // 4. ACK the message — tells Redis this consumer processed it successfully
      await this.redis.xack(streamKey, CONSUMER_GROUP, messageId);

      this.logger.log(`✅ segment processed & acked | messageId=${messageId}`);
    } catch (err) {
      this.logger.error(
        `Failed to process segment | messageId=${messageId}`,
        err,
      );
      // Do NOT ack — Redis will redeliver to another consumer after visibility timeout
      // XAUTOCLAIM handles this in Phase 10 (hardening)
    }
  }

  // ── Postgres Persistence ──────────────────────────────────────────────────

  private async persistSegment(payload: StreamPayload): Promise<TranscriptionSegment> {
    // Upsert by segment_id from the Go bot to guarantee idempotency.
    // If a message is redelivered (consumer crashed after write but before ack),
    // we won't create a duplicate row.
    const existing = await this.segmentRepo
      .createQueryBuilder('s')
      .where('s.roomId = :roomId', { roomId: payload.roomId })
      .andWhere('s.startedAt = :startedAt', {
        startedAt: new Date(parseInt(payload.startedAt)),
      })
      .andWhere('s.speakerId = :speakerId', { speakerId: payload.speakerId })
      .andWhere('s.text = :text', { text: payload.text })
      .getOne();

    if (existing) {
      this.logger.warn(`Duplicate segment detected, skipping insert | room=${payload.roomId}`);
      return existing;
    }

    const segment = this.segmentRepo.create({
      roomId: payload.roomId,
      speakerId: payload.speakerId,
      text: payload.text,
      startedAt: new Date(parseInt(payload.startedAt)),
      endedAt: new Date(parseInt(payload.endedAt)),
    });

    return this.segmentRepo.save(segment);
  }

  // ── GraphQL Query — History ───────────────────────────────────────────────

  async getHistory(
    roomId: string,
    limit = 50,
  ): Promise<TranscriptSegment[]> {
    const segments = await this.segmentRepo.find({
      where: { roomId },
      order: { startedAt: 'ASC' },
      take: limit,
    });

    return segments.map((s) => ({
      id: s.id,
      roomId: s.roomId,
      speakerId: s.speakerId,
      text: s.text,
      startedAt: s.startedAt.toISOString(),
      endedAt: s.endedAt.toISOString(),
    }));
  }

  // ── Stream Discovery ──────────────────────────────────────────────────────
  // Scans Redis for all keys matching transcriptions:* 
  // This lets us handle dynamically created rooms without config changes

  private async discoverStreams(): Promise<string[]> {
    const keys: string[] = [];
    let cursor = '0';

    do {
      const [nextCursor, found] = await this.redis.scan(
        cursor,
        'MATCH', `${STREAM_KEY_PREFIX}*`,
        'COUNT', '100',
      );
      cursor = nextCursor;
      keys.push(...found);
    } while (cursor !== '0');

    return keys;
  }

  // ── Consumer Group Bootstrap ──────────────────────────────────────────────
  // Creates the consumer group on each stream if it doesn't exist yet.
  // XGROUP CREATE with $ means: start reading from the latest message
  // (don't replay history — that's already in Postgres)

  private async ensureConsumerGroups(streamKeys: string[]) {
    for (const key of streamKeys) {
      try {
        await this.redis.xgroup('CREATE', key, CONSUMER_GROUP, '$', 'MKSTREAM');
      } catch (err: any) {
        // BUSYGROUP = group already exists — this is expected and fine
        if (!err.message?.includes('BUSYGROUP')) {
          this.logger.error(`Failed to create consumer group for ${key}`, err);
        }
      }
    }
  }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

interface StreamPayload {
  segmentId: string;
  roomId: string;
  speakerId: string;
  text: string;
  startedAt: string; // unix ms as string
  endedAt: string;   // unix ms as string
}

// Redis Stream fields come back as a flat string array: [key, val, key, val, ...]
function parseStreamFields(fields: string[]): StreamPayload {
  const map: Record<string, string> = {};
  for (let i = 0; i < fields.length; i += 2) {
    map[fields[i]] = fields[i + 1];
  }
  return {
    segmentId: map['segment_id'],
    roomId: map['room_id'],
    speakerId: map['speaker_id'],
    text: map['text'],
    startedAt: map['started_at'],
    endedAt: map['ended_at'],
  };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}