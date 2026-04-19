package livekit

import (
	"context"
	"log/slog"
	"net/http"
	"sync"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/webhook"

	"github.com/yourname/transcription-bot/internal/config"
	redisPkg "github.com/yourname/transcription-bot/internal/redis"
)

// WebhookHandler verifies incoming LiveKit webhook events and
// dispatches bot spawning for real participant joins.
type WebhookHandler struct {
	cfg       *config.Config
	provider  auth.KeyProvider
	locker    *redisPkg.RoomLocker
	publisher *redisPkg.Publisher

	// roomContexts tracks a cancel func per active room so we can
	// stop the bot goroutine cleanly on room_finished
	roomContexts sync.Map // map[roomID string] context.CancelFunc
}

func NewWebhookHandler(
	cfg *config.Config,
	locker *redisPkg.RoomLocker,
	publisher *redisPkg.Publisher,
) *WebhookHandler {
	return &WebhookHandler{
		cfg:       cfg,
		provider:  auth.NewSimpleKeyProvider(cfg.LiveKitAPIKey, cfg.LiveKitAPISecret),
		locker:    locker,
		publisher: publisher,
	}
}

func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	event, err := webhook.ReceiveWebhookEvent(r, h.provider)
	if err != nil {
		slog.Error("webhook verification failed", "error", err, "remote_addr", r.RemoteAddr)
		http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
		return
	}

	slog.Info("webhook received", "event", event.Event)

	switch event.Event {

	case "participant_joined":
		participant := event.GetParticipant()
		room := event.GetRoom()

		if participant == nil || room == nil {
			w.WriteHeader(http.StatusOK)
			return
		}

		if participant.Identity == h.cfg.BotIdentity {
			slog.Info("ignoring bot's own join event", "room", room.Name)
			w.WriteHeader(http.StatusOK)
			return
		}

		go h.handleParticipantJoined(room.Name)

	case "room_finished":
		room := event.GetRoom()
		if room == nil {
			w.WriteHeader(http.StatusOK)
			return
		}

		go h.handleRoomFinished(room.Name)
	}

	w.WriteHeader(http.StatusOK)
}

func (h *WebhookHandler) handleParticipantJoined(roomID string) {
	ctx := context.Background()

	acquired, err := h.locker.AcquireLock(ctx, roomID)
	if err != nil {
		slog.Error("failed to acquire room lock", "room", roomID, "error", err)
		return
	}
	if !acquired {
		slog.Info("bot already active for room — skipping", "room", roomID)
		return
	}

	// Create a cancellable context for this room's bot lifetime
	roomCtx, cancel := context.WithCancel(context.Background())
	h.roomContexts.Store(roomID, cancel)

	slog.Info("✅ room lock acquired — spawning bot", "room", roomID)

	// SpawnBot blocks until roomCtx is cancelled
	go SpawnBot(roomCtx, h.cfg, roomID, h.locker, h.publisher)
}

func (h *WebhookHandler) handleRoomFinished(roomID string) {
	// Cancel the bot's context → unblocks SpawnBot's <-ctx.Done()
	if val, ok := h.roomContexts.LoadAndDelete(roomID); ok {
		cancel := val.(context.CancelFunc)
		cancel()
		slog.Info("🛑 bot context cancelled for room", "room", roomID)
	}

	ctx := context.Background()
	if err := h.locker.ReleaseLock(ctx, roomID); err != nil {
		slog.Error("failed to release room lock", "room", roomID, "error", err)
		return
	}

	slog.Info("🔓 room lock released", "room", roomID)
}
