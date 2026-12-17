import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { ConfigService } from '@nestjs/config';
import { TranscriptionSegment } from '../transcription/transcription.entity';

@Module({
  imports: [
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        type: 'postgres',
        url: config.getOrThrow<string>('DATABASE_URL'),
        ssl: { rejectUnauthorized: false }, // required for Neon
        entities: [TranscriptionSegment],
        synchronize: false, // schema managed by SQL migrations in /infra
        logging: config.get('NODE_ENV') === 'development',
        extra: {
          // Neon serverless works best with a small pool
          max: 10,
          idleTimeoutMillis: 30000,
          connectionTimeoutMillis: 5000,
        },
      }),
    }),
  ],
})
export class DatabaseModule {}