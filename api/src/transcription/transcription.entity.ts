import {
  Entity,
  PrimaryGeneratedColumn,
  Column,
  CreateDateColumn,
  Index,
} from 'typeorm';

@Entity('transcription_segments')
@Index('idx_segments_room_time', ['roomId', 'startedAt'])
export class TranscriptionSegment {
  @PrimaryGeneratedColumn('uuid')
  id: string;

  @Column({ name: 'room_id', type: 'text' })
  roomId: string;

  @Column({ name: 'speaker_id', type: 'text' })
  speakerId: string;

  @Column({ type: 'text' })
  text: string;

  @Column({ name: 'started_at', type: 'timestamptz' })
  startedAt: Date;

  @Column({ name: 'ended_at', type: 'timestamptz' })
  endedAt: Date;

  @CreateDateColumn({ name: 'created_at', type: 'timestamptz' })
  createdAt: Date;
}