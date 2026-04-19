package livekit

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"

	"github.com/yourname/transcription-bot/internal/config"
	redisPkg "github.com/yourname/transcription-bot/internal/redis"
	"github.com/yourname/transcription-bot/internal/soniox"
)

// SpawnBot connects to a LiveKit room as a silent bot participant,
// subscribes to all audio tracks, and pipes them through Soniox for transcription.
// It blocks until ctx is cancelled (i.e. room_finished webhook fires).
func SpawnBot(
	ctx context.Context,
	cfg *config.Config,
	roomID string,
	locker *redisPkg.RoomLocker,
	publisher *redisPkg.Publisher,
) {
	log := slog.With("room", roomID, "bot", cfg.BotIdentity)
	log.Info("🤖 spawning bot")

	// Refreshes the Redis SETNX lock every half-TTL to prevent expiry
	// during long-running sessions (e.g. a 2-hour meeting)
	refreshInterval := time.Duration(cfg.BotLockTTL/2) * time.Second
	lockTicker := time.NewTicker(refreshInterval)
	defer lockTicker.Stop()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-lockTicker.C:
				if err := locker.RefreshLock(context.Background(), roomID); err != nil {
					log.Error("failed to refresh room lock", "error", err)
				} else {
					log.Info("🔒 room lock refreshed")
				}
			}
		}
	}()

	// ── Connect to LiveKit room ───────────────────────────────────────────
	roomCB := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(
				track *webrtc.TrackRemote,
				pub *lksdk.RemoteTrackPublication,
				rp *lksdk.RemoteParticipant,
			) {
				// Only handle audio tracks
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}

				log.Info("🎧 subscribed to audio track",
					"participant", rp.Identity(),
					"track", track.ID(),
				)

				// Each audio track gets its own Soniox session in a goroutine
				go handleAudioTrack(ctx, cfg, roomID, rp.Identity(), track, publisher, log)
			},
		},
	}

	room, err := lksdk.ConnectToRoom(
		cfg.LiveKitURL,
		lksdk.ConnectInfo{
			APIKey:              cfg.LiveKitAPIKey,
			APISecret:           cfg.LiveKitAPISecret,
			RoomName:            roomID,
			ParticipantIdentity: cfg.BotIdentity,
		},
		roomCB,
	)
	if err != nil {
		log.Error("failed to connect bot to LiveKit room", "error", err)
		return
	}
	defer func() {
		room.Disconnect()
		log.Info("🔌 bot disconnected from room")
	}()

	log.Info("✅ bot connected to LiveKit room")

	// Block until the room_finished webhook cancels this context
	<-ctx.Done()
	log.Info("🛑 bot context cancelled — beginning cleanup")
}

// handleAudioTrack manages one Soniox streaming session for one participant's
// audio track. It runs in its own goroutine and exits when ctx is cancelled
// or the track ends.
func handleAudioTrack(
	ctx context.Context,
	cfg *config.Config,
	roomID string,
	speakerID string,
	track *webrtc.TrackRemote,
	publisher *redisPkg.Publisher,
	log *slog.Logger,
) {
	log = log.With("speaker", speakerID, "track", track.ID())
	log.Info("🔊 starting audio pipeline for track")

	// Buffered channel — decouples the LiveKit track reader from the Soniox writer.
	// Buffer size 100 gives ~1s headroom at 10ms frames before backpressure.
	audioIn := make(chan []byte, 100)

	// segmentOut receives fully assembled final segments from Soniox
	segmentOut := make(chan soniox.Segment, 50)

	sonioxClient := soniox.NewClient(cfg.SonioxAPIKey)

	// ── Goroutine A: read raw PCM frames from the LiveKit track ──────────
	go func() {
		defer close(audioIn)

		for {
			// Check context first
			select {
			case <-ctx.Done():
				return
			default:
			}

			// ReadRTP returns the next RTP packet from the track
			pkt, _, err := track.ReadRTP()
			if err != nil {
				if ctx.Err() != nil {
					return // clean shutdown
				}
				slog.Error("RTP read error", "error", err, "speaker", speakerID)
				return
			}

			// pkt.Payload is the raw Opus frame — send directly to Soniox
			if len(pkt.Payload) == 0 {
				continue
			}

			select {
			case audioIn <- pkt.Payload:
			case <-ctx.Done():
				return
			default:
				// Drop frame if buffer is full — prevents blocking the RTP reader
				// Under normal conditions this should never happen
				slog.Warn("audio buffer full — dropping frame", "speaker", speakerID)
			}
		}
	}()

	// ── Goroutine B: stream audio to Soniox, emit segments ───────────────
	go func() {
		defer close(segmentOut)

		if err := sonioxClient.Stream(ctx, audioIn, segmentOut); err != nil {
			log.Error("soniox stream error", "error", err)
		}
	}()

	// ── Main: consume final segments → publish to Redis Stream ────────────
	for {
		select {
		case <-ctx.Done():
			return

		case seg, ok := <-segmentOut:
			if !ok {
				log.Info("segment channel closed — track pipeline complete")
				return
			}

			payload := redisPkg.TranscriptPayload{
				SegmentID: uuid.New().String(),
				RoomID:    roomID,
				SpeakerID: speakerID,
				Text:      seg.Text,
				StartedAt: seg.StartedAt,
				EndedAt:   seg.EndedAt,
			}

			if err := publisher.Publish(ctx, payload); err != nil {
				log.Error("failed to publish segment to Redis", "error", err)
			}
		}
	}
}
