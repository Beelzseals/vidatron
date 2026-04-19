package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type RoomLocker struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRoomLocker(client *redis.Client, ttlSeconds int) *RoomLocker {
	return &RoomLocker{
		client: client,
		ttl:    time.Duration(ttlSeconds) * time.Second,
	}
}

func (l *RoomLocker) lockKey(roomID string) string {
	return fmt.Sprintf("bot:lock:%s", roomID)
}

// AcquireLock attempts an atomic SET NX EX on the room key.
//
// Returns:
//   - (true,  nil) → lock acquired, this instance should spawn the bot
//   - (false, nil) → another instance already holds the lock, skip
//   - (false, err) → Redis error, treat as skip + log
func (l *RoomLocker) AcquireLock(ctx context.Context, roomID string) (bool, error) {
	acquired, err := l.client.SetNX(ctx, l.lockKey(roomID), "1", l.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("SETNX failed for room %q: %w", roomID, err)
	}
	return acquired, nil
}

// ReleaseLock deletes the room lock key.
// Called when the room ends (room_finished webhook event).
func (l *RoomLocker) ReleaseLock(ctx context.Context, roomID string) error {
	if err := l.client.Del(ctx, l.lockKey(roomID)).Err(); err != nil {
		return fmt.Errorf("DEL failed for room %q: %w", roomID, err)
	}
	return nil
}

// RefreshLock extends the TTL of an active lock.
// The bot goroutine calls this on a ticker to keep the lock alive
// during long-running sessions (implemented in Phase 3).
func (l *RoomLocker) RefreshLock(ctx context.Context, roomID string) error {
	if err := l.client.Expire(ctx, l.lockKey(roomID), l.ttl).Err(); err != nil {
		return fmt.Errorf("EXPIRE failed for room %q: %w", roomID, err)
	}
	return nil
}
