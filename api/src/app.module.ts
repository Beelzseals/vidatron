import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { GraphQLModule } from '@nestjs/graphql';
import { ApolloDriver, ApolloDriverConfig } from '@nestjs/apollo';
import { join } from 'path';

import { RedisModule } from './redis/redis.module';
import { DatabaseModule } from './database/database.module';
import { TranscriptionModule } from './transcription/transcription.module';

@Module({
  imports: [
    // Config — loads .env automatically
    ConfigModule.forRoot({ isGlobal: true }),

    // Redis — global, shared across all modules
    RedisModule,

    // Postgres via TypeORM
    DatabaseModule,

    // GraphQL — code-first, WebSocket subscriptions via graphql-ws
    GraphQLModule.forRoot<ApolloDriverConfig>({
      driver: ApolloDriver,
      autoSchemaFile: join(process.cwd(), 'src/schema.gql'),
      sortSchema: true,
      playground: true,          // disable in production
      subscriptions: {
        'graphql-ws': true,       // modern WS protocol — matches our frontend client
        'subscriptions-transport-ws': false,
      },
    }),

    // Feature modules
    TranscriptionModule,
  ],
})
export class AppModule {}