package livekit

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/webhook"

	"github.com/yourname/transcription-bot/internal/config"
	redisClient "github.com/yourname/transcription-bot/internal/redis"
)

// WebhookHandler verifies incoming LiveKit webhook events and
// dispatches bot spawning for real participant joins.
type WebhookHandler struct {
	cfg      *config.Config
	provider auth.KeyProvider
	locker   *redisClient.RoomLocker
}

func NewWebhookHandler(cfg *config.Config, locker *redisClient.RoomLocker) *WebhookHandler {
	// SimpleKeyProvider validates the JWT signature on each webhook
	// using the API key/secret pair — this is LiveKit's recommended approach
	provider := auth.NewSimpleKeyProvider(cfg.LiveKitAPIKey, cfg.LiveKitAPISecret)

	return &WebhookHandler{
		cfg:      cfg,
		provider: provider,
		locker:   locker,
	}
}

func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// ReceiveWebhookEvent reads, verifies, and parses the webhook in one call
	event, err := webhook.ReceiveWebhookEvent(r, h.provider)
	if err != nil {
		slog.Error("webhook verification failed — possible spoofed request",
			"error", err,
			"remote_addr", r.RemoteAddr,
		)
		http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
		return
	}

	slog.Info("webhook received", "event", event.Event)

	switch event.Event {

	case "participant_joined":
		participant := event.GetParticipant()
		room := event.GetRoom()

		if participant == nil || room == nil {
			slog.Warn("participant_joined event missing data, skipping")
			w.WriteHeader(http.StatusOK)
			return
		}

		// ignore the bot's own join event to prevent infinite spawn loops.
		if participant.Identity == h.cfg.BotIdentity {
			slog.Info("ignoring bot's own join event",
				"room", room.Name,
				"identity", participant.Identity,
			)
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("real participant joined, attempting bot spawn",
			"room", room.Name,
			"participant", participant.Identity,
		)

		// Run in goroutine — webhook must return quickly (LiveKit has a timeout)
		go h.handleParticipantJoined(room.Name)

	case "room_finished":
		room := event.GetRoom()
		if room == nil {
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("room finished, releasing lock", "room", room.Name)
		go h.handleRoomFinished(room.Name)
	}

	w.WriteHeader(http.StatusOK)
}

// handleParticipantJoined attempts to acquire the room lock and spawn a bot.
// The lock ensures only ONE bot spawns per room across all 50 Go instances.
func (h *WebhookHandler) handleParticipantJoined(roomID string) {
	ctx := context.Background()

	acquired, err := h.locker.AcquireLock(ctx, roomID)
	if err != nil {
		slog.Error("failed to acquire room lock",
			"room", roomID,
			"error", err,
		)
		return
	}

	if !acquired {
		slog.Info("Bot already active for room — skipping duplicate spawn",
			"room", roomID,
		)
		return
	}

	slog.Info("Room lock acquired — spawning bot", "room", roomID)

	SpawnBot(ctx, h.cfg, roomID, h.locker)
}

// handleRoomFinished releases the Redis lock so a future room with
// the same ID can get a fresh bot.
func (h *WebhookHandler) handleRoomFinished(roomID string) {
	ctx := context.Background()

	if err := h.locker.ReleaseLock(ctx, roomID); err != nil {
		slog.Error("Failed to release room lock",
			"room", roomID,
			"error", err,
		)
		return
	}

	slog.Info("Room lock released", "room", roomID)
}
