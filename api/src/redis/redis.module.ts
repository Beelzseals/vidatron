import { Module, Global } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import Redis from 'ioredis';
import { REDIS_CLIENT, REDIS_SUBSCRIBER_CLIENT } from './redis.constants';

// Global so every module can inject Redis without re-importing
@Global()
@Module({
  providers: [
    {
      provide: REDIS_CLIENT,
      inject: [ConfigService],
      useFactory: (config: ConfigService) => {
        const client = new Redis(config.getOrThrow<string>('REDIS_URL'), {
          maxRetriesPerRequest: null, // required for blocking commands (XREADGROUP)
          enableReadyCheck: true,
          lazyConnect: false,
        });

        client.on('connect', () => console.log('✅ Redis client connected'));
        client.on('error', (err) => console.error('❌ Redis client error', err));

        return client;
      },
    },
    {
      // Separate client for Pub/Sub — a subscribed ioredis client
      // cannot be used for regular commands
      provide: REDIS_SUBSCRIBER_CLIENT,
      inject: [ConfigService],
      useFactory: (config: ConfigService) => {
        const client = new Redis(config.getOrThrow<string>('REDIS_URL'), {
          maxRetriesPerRequest: null,
          enableReadyCheck: true,
          lazyConnect: false,
        });

        client.on('connect', () => console.log('✅ Redis subscriber client connected'));
        client.on('error', (err) => console.error('❌ Redis subscriber error', err));

        return client;
      },
    },
  ],
  exports: [REDIS_CLIENT, REDIS_SUBSCRIBER_CLIENT],
})
export class RedisModule {}