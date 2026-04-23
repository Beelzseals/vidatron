import { ObjectType, Field, ID } from '@nestjs/graphql';

@ObjectType()
export class TranscriptSegment {
  @Field(() => ID)
  id: string;

  @Field()
  roomId: string;

  @Field()
  speakerId: string;

  @Field()
  text: string;

  @Field()
  startedAt: string; // ISO string — easier for frontend to consume

  @Field()
  endedAt: string;
}