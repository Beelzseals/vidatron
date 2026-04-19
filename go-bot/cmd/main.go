package main

import (
	"log/slog"
	"net/http"
	"os"

	"github.com/yourname/transcription-bot/internal/config"
	livekitPkg "github.com/yourname/transcription-bot/internal/livekit"
	redisPkg "github.com/yourname/transcription-bot/internal/redis"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	slog.Info("config loaded",
		"port", cfg.BotServerPort,
		"livekit_url", cfg.LiveKitURL,
		"bot_identity", cfg.BotIdentity,
		"lock_ttl_seconds", cfg.BotLockTTL,
	)

	// ── Redis ─────────────────────────────────────────────────────────────
	redisConn, err := redisPkg.NewClient(cfg.RedisURL)
	if err != nil {
		slog.Error("failed to connect to Redis", "error", err)
		os.Exit(1)
	}
	defer redisConn.Close()
	slog.Info("✅ connected to Redis", "url", cfg.RedisURL)

	// ── Room Locker + Publisher ───────────────────────────────────────────
	locker := redisPkg.NewRoomLocker(redisConn, cfg.BotLockTTL)
	publisher := redisPkg.NewPublisher(redisConn, cfg.RedisStreamMaxLen)

	// ── HTTP Routes ───────────────────────────────────────────────────────
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok","service":"go-bot"}`))
	})

	mux.HandleFunc("/livekit/token", livekitPkg.TokenHandler(cfg))

	// Pass publisher into webhook handler
	webhookHandler := livekitPkg.NewWebhookHandler(cfg, locker, publisher)
	mux.Handle("/livekit/webhook", webhookHandler)

	addr := ":" + cfg.BotServerPort
	slog.Info("🚀 Go Bot server starting", "addr", addr)

	if err := http.ListenAndServe(addr, mux); err != nil {
		slog.Error("server crashed", "error", err)
		os.Exit(1)
	}
}
