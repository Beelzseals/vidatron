package livekit

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/yourname/transcription-bot/internal/config"
)

type tokenRequest struct {
	RoomName string `json:"roomName"` // e.g. "test-room-1"
	Identity string `json:"identity"` // e.g. "alice"
}

type tokenResponse struct {
	Token string `json:"token"`
	URL   string `json:"url"` // LiveKit server URL — needed by the browser SDK
}

// TokenHandler generates a signed LiveKit access token for a participant.
// Used by the Next.js frontend and for manual testing via meet.livekit.io.
func TokenHandler(cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Read query params: /livekit/token?roomName=test-room&identity=alice
		roomName := r.URL.Query().Get("roomName")
		identity := r.URL.Query().Get("identity")

		if roomName == "" || identity == "" {
			http.Error(w, "roomName and identity are required", http.StatusBadRequest)
			return
		}

		// Build and sign the access token
		at := auth.NewAccessToken(cfg.LiveKitAPIKey, cfg.LiveKitAPISecret)

		grant := &auth.VideoGrant{
			RoomJoin: true,
			Room:     roomName,
		}

		at.SetVideoGrant(grant).
			SetIdentity(identity).
			SetValidFor(2 * time.Hour)

		token, err := at.ToJWT()
		if err != nil {
			slog.Error("failed to generate token", "error", err)
			http.Error(w, "failed to generate token", http.StatusInternalServerError)
			return
		}

		slog.Info("🎟️  token generated",
			"room", roomName,
			"identity", identity,
		)

		w.Header().Set("Content-Type", "application/json")
		// Allow the Next.js dev server to call this endpoint
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(tokenResponse{
			Token: token,
			URL:   cfg.LiveKitURL,
		})
	}
}
