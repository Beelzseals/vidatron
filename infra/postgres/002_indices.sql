-- Primary query: fetch segments for a room ordered by time
CREATE INDEX IF NOT EXISTS idx_segments_room_time
  ON transcription_segments(room_id, started_at ASC);

-- Used for history cursor lookups
CREATE INDEX IF NOT EXISTS idx_segments_room_started
  ON transcription_segments(room_id, started_at DESC);