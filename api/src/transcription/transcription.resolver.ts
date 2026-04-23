import { Resolver, Query, Subscription, Args, Int } from '@nestjs/graphql';
import { Inject } from '@nestjs/common';
import { TranscriptSegment } from './transcription.model';
import { TranscriptionService, pubSub } from './transcription.service';
import { GRAPHQL_PUBSUB_TRIGGER } from '../redis/redis.constants';

@Resolver(() => TranscriptSegment)
export class TranscriptionResolver {
  constructor(private readonly transcriptionService: TranscriptionService) {}

  // ── Query: fetch historical segments from Postgres ────────────────────────
  @Query(() => [TranscriptSegment], { name: 'transcriptHistory' })
  async getHistory(
    @Args('roomId', { type: () => String }) roomId: string,
    @Args('limit', { type: () => Int, nullable: true, defaultValue: 50 })
    limit: number,
  ): Promise<TranscriptSegment[]> {
    return this.transcriptionService.getHistory(roomId, limit);
  }

  // ── Subscription: live transcript stream ──────────────────────────────────
  // The filter function ensures each client only receives events
  // for the specific roomId they subscribed to
  @Subscription(() => TranscriptSegment, {
    name: 'transcriptAdded',
    filter: (payload, variables) => payload.roomId === variables.roomId,
    resolve: (payload) => payload.transcriptAdded,
  })
  transcriptAdded(
    @Args('roomId', { type: () => String }) roomId: string,
  ) {
    return pubSub.asyncIterableIterator(GRAPHQL_PUBSUB_TRIGGER);
  }
}