package redis

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const streamKeyPrefix = "transcriptions:"

// TranscriptPayload is the structured message written to the Redis Stream.
// All fields are strings because Redis Stream field values are strings.
type TranscriptPayload struct {
	SegmentID string
	RoomID    string
	SpeakerID string
	Text      string
	StartedAt time.Time
	EndedAt   time.Time
}

// Publisher writes final transcript segments to a per-room Redis Stream.
type Publisher struct {
	client *redis.Client
	maxLen int64
}

func NewPublisher(client *redis.Client, maxLen int64) *Publisher {
	return &Publisher{
		client: client,
		maxLen: maxLen,
	}
}

func (p *Publisher) streamKey(roomID string) string {
	return fmt.Sprintf("%s%s", streamKeyPrefix, roomID)
}

// Publish performs an XADD with approximate trimming (~MAXLEN).
// Approximate trimming (the ~ flag) is far more performant than exact trimming —
// Redis can delay trimming to amortize the cost across many writes.
func (p *Publisher) Publish(ctx context.Context, payload TranscriptPayload) error {
	args := &redis.XAddArgs{
		Stream: p.streamKey(payload.RoomID),
		MaxLen: p.maxLen,
		Approx: true, // ~MAXLEN — better performance at scale
		ID:     "*",  // auto-generate stream ID
		Values: map[string]interface{}{
			"segment_id": payload.SegmentID,
			"room_id":    payload.RoomID,
			"speaker_id": payload.SpeakerID,
			"text":       payload.Text,
			"started_at": strconv.FormatInt(payload.StartedAt.UnixMilli(), 10),
			"ended_at":   strconv.FormatInt(payload.EndedAt.UnixMilli(), 10),
		},
	}

	id, err := p.client.XAdd(ctx, args).Result()
	if err != nil {
		return fmt.Errorf("XADD failed for room %q: %w", payload.RoomID, err)
	}

	slog.Info("📨 published segment to Redis Stream",
		"stream", p.streamKey(payload.RoomID),
		"message_id", id,
		"speaker", payload.SpeakerID,
		"text_preview", truncate(payload.Text, 50),
	)

	return nil
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
