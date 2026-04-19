package livekit

import (
	"context"
	"log/slog"

	"github.com/yourname/transcription-bot/internal/config"
	redisClient "github.com/yourname/transcription-bot/internal/redis"
)

// SpawnBot launches a bot participant into the given LiveKit room.
func SpawnBot(
	ctx context.Context,
	cfg *config.Config,
	roomID string,
	locker *redisClient.RoomLocker,
) {
	slog.Info("[STUB] SpawnBot called — full implementation in Phase 3",
		"room", roomID,
		"bot_identity", cfg.BotIdentity,
	)

}
