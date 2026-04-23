import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { TranscriptionSegment } from './transcription.entity';
import { TranscriptionService } from './transcription.service';
import { TranscriptionResolver } from './transcription.resolver';

@Module({
  imports: [TypeOrmModule.forFeature([TranscriptionSegment])],
  providers: [TranscriptionService, TranscriptionResolver],
})
export class TranscriptionModule {}