package config

import (
	"fmt"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

type Config struct {
	BotServerPort string

	LiveKitURL       string
	LiveKitAPIKey    string
	LiveKitAPISecret string

	SonioxAPIKey string

	RedisURL          string
	RedisStreamMaxLen int64

	BotIdentity string
	BotLockTTL  int // seconds
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	cfg := &Config{
		BotServerPort:    getEnv("BOT_PORT", "8080"),
		LiveKitURL:       mustGetEnv("LIVEKIT_URL"),
		LiveKitAPIKey:    mustGetEnv("LIVEKIT_API_KEY"),
		LiveKitAPISecret: mustGetEnv("LIVEKIT_API_SECRET"),
		SonioxAPIKey:     mustGetEnv("SONIOX_API_KEY"),
		RedisURL:         getEnv("REDIS_URL", "redis://localhost:6379"),
		BotIdentity:      getEnv("BOT_IDENTITY", "transcription-bot"),
	}

	maxLen, err := strconv.ParseInt(getEnv("REDIS_STREAM_MAXLEN", "10000"), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid REDIS_STREAM_MAXLEN: %w", err)
	}
	cfg.RedisStreamMaxLen = maxLen

	lockTTL, err := strconv.Atoi(getEnv("BOT_LOCK_TTL_SECONDS", "30"))
	if err != nil {
		return nil, fmt.Errorf("invalid BOT_LOCK_TTL_SECONDS: %w", err)
	}
	cfg.BotLockTTL = lockTTL

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

// mustGetEnv panics early at startup if a required variable is missing.
// Fail-fast is intentional — a misconfigured bot should never silently run.
func mustGetEnv(key string) string {
	val := os.Getenv(key)
	if val == "" {
		panic(fmt.Sprintf("required environment variable %q is not set", key))
	}
	return val
}
