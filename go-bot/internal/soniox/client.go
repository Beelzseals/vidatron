package soniox

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"nhooyr.io/websocket"
	"nhooyr.io/websocket/wsjson"
)

// ✅ Correct Soniox WebSocket endpoint
const sonioxWSURL = "wss://stt-rt.soniox.com/transcribe-websocket"

// ── Wire types ────────────────────────────────────────────────────────────────

// startRequest is the first TEXT message sent to Soniox after the WS handshake.
// All fields must match the Soniox API spec exactly.
type startRequest struct {
	APIKey        string   `json:"api_key"`
	Model         string   `json:"model"`          // required: e.g. "stt-rt-preview"
	AudioFormat   string   `json:"audio_format"`   // "opus" — matches LiveKit RTP payload
	NumChannels   int      `json:"num_channels"`   // 1 = mono
	SampleRate    int      `json:"sample_rate"`    // 48000 Hz = LiveKit default
	LanguageHints []string `json:"language_hints"` // ["en"] improves accuracy
}

// Token is one recognised word returned by Soniox.
type Token struct {
	Text    string `json:"text"`
	StartMs int64  `json:"start_ms"`
	EndMs   int64  `json:"end_ms"`
	IsFinal bool   `json:"is_final"`
}

// transcribeResponse is one JSON message received from Soniox.
type transcribeResponse struct {
	Tokens       []Token `json:"tokens"`
	Finished     bool    `json:"finished"`      // true = stream complete, connection closing
	ErrorCode    int     `json:"error_code"`    // non-zero = Soniox error
	ErrorMessage string  `json:"error_message"` // human-readable error
}

// ── Public result type ────────────────────────────────────────────────────────

// Segment is a fully assembled final transcript segment.
type Segment struct {
	Text      string
	StartedAt time.Time
	EndedAt   time.Time
}

// ── Client ────────────────────────────────────────────────────────────────────

type Client struct {
	apiKey string
}

func NewClient(apiKey string) *Client {
	return &Client{apiKey: apiKey}
}

// Stream opens a Soniox WebSocket session and processes audio until ctx is
// cancelled or the track ends (audioIn is closed).
//
// audioIn   — receives raw Opus RTP payloads from the LiveKit track reader
// segmentOut — emits assembled final segments upstream to the Redis publisher
func (c *Client) Stream(
	ctx context.Context,
	audioIn <-chan []byte,
	segmentOut chan<- Segment,
) error {
	// ── 1. Dial Soniox ────────────────────────────────────────────────────
	conn, _, err := websocket.Dial(ctx, sonioxWSURL, &websocket.DialOptions{
		// Soniox requires no special subprotocol
	})
	if err != nil {
		return fmt.Errorf("soniox dial failed: %w", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "stream ended")

	slog.Info("🔌 soniox WebSocket connected")

	// ── 2. Send start config as the first TEXT frame ───────────────────────
	// Important: this MUST be a text/JSON frame, not binary
	startMsg := startRequest{
		APIKey:        c.apiKey,
		Model:         "stt-rt-preview", // use stt-rt-v4 for production
		AudioFormat:   "opus",           // LiveKit RTP payloads are Opus encoded
		NumChannels:   1,                // mono
		SampleRate:    48000,            // LiveKit default sample rate
		LanguageHints: []string{"en"},
	}

	if err := wsjson.Write(ctx, conn, startMsg); err != nil {
		return fmt.Errorf("soniox start request failed: %w", err)
	}

	slog.Info("✅ soniox session configured", "model", startMsg.Model, "format", startMsg.AudioFormat)

	var wg sync.WaitGroup

	// ── 3. Goroutine: send audio frames as BINARY frames ──────────────────
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			// Send empty binary frame = end-of-audio signal to Soniox
			// This tells Soniox to finalize all pending tokens and close
			if err := conn.Write(ctx, websocket.MessageBinary, []byte{}); err != nil {
				slog.Warn("failed to send end-of-audio frame", "error", err)
			}
			slog.Info("📭 sent end-of-audio signal to soniox")
		}()

		for {
			select {
			case <-ctx.Done():
				return
			case frame, ok := <-audioIn:
				if !ok {
					// audioIn closed — track ended naturally
					return
				}
				if len(frame) == 0 {
					continue // skip empty frames
				}
				if err := conn.Write(ctx, websocket.MessageBinary, frame); err != nil {
					if ctx.Err() != nil {
						return // context cancelled — not an error
					}
					slog.Error("failed to write audio frame", "error", err)
					return
				}
			}
		}
	}()

	// ── 4. Goroutine: receive + assemble transcript tokens ────────────────
	wg.Add(1)
	go func() {
		defer wg.Done()

		// pendingTokens buffers non-final tokens until a final one flushes them
		var pendingTokens []Token

		for {
			_, reader, err := conn.Reader(ctx)
			if err != nil {
				// Clean exits — not errors
				if ctx.Err() != nil {
					return
				}
				if websocket.CloseStatus(err) == websocket.StatusNormalClosure ||
					websocket.CloseStatus(err) == websocket.StatusGoingAway {
					slog.Info("🔌 soniox connection closed normally")
					return
				}
				slog.Error("soniox reader error", "error", err)
				return
			}

			rawBytes, err := io.ReadAll(reader)
			if err != nil {
				slog.Error("failed to read soniox message", "error", err)
				continue
			}

			var resp transcribeResponse
			if err := json.Unmarshal(rawBytes, &resp); err != nil {
				slog.Error("failed to parse soniox response",
					"error", err,
					"raw", string(rawBytes),
				)
				continue
			}

			// ── Handle Soniox-level errors ─────────────────────────────────
			if resp.ErrorCode != 0 {
				slog.Error("soniox API error",
					"code", resp.ErrorCode,
					"message", resp.ErrorMessage,
				)
				return
			}

			// ── Handle stream finished ─────────────────────────────────────
			if resp.Finished {
				slog.Info("✅ soniox stream finished")
				// Flush any remaining pending tokens as a final segment
				if len(pendingTokens) > 0 {
					seg := assembleSegment(pendingTokens)
					select {
					case segmentOut <- seg:
					case <-ctx.Done():
					}
				}
				return
			}

			// ── Accumulate + flush on finals ───────────────────────────────
			pendingTokens = append(pendingTokens, resp.Tokens...)

			hasFinal := false
			for _, t := range resp.Tokens {
				if t.IsFinal {
					hasFinal = true
					break
				}
			}

			if hasFinal && len(pendingTokens) > 0 {
				seg := assembleSegment(pendingTokens)
				pendingTokens = nil

				slog.Info("💬 final segment assembled", "text", seg.Text)

				select {
				case segmentOut <- seg:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	wg.Wait()
	return nil
}

// assembleSegment collapses a slice of tokens into one Segment.
func assembleSegment(tokens []Token) Segment {
	var sb strings.Builder
	var startMs, endMs int64

	for i, t := range tokens {
		sb.WriteString(t.Text)
		if i == 0 {
			startMs = t.StartMs
		}
		endMs = t.EndMs
	}

	return Segment{
		Text:      strings.TrimSpace(sb.String()),
		StartedAt: time.UnixMilli(startMs),
		EndedAt:   time.UnixMilli(endMs),
	}
}
