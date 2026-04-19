package soniox

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"nhooyr.io/websocket"
	"nhooyr.io/websocket/wsjson"
)

const sonioxWSURL = "wss://api.soniox.com/transcribe-websocket"

// ── Wire types ────────────────────────────────────────────────────────────────

// startRequest is the first message sent to Soniox after connecting.
type startRequest struct {
	APIKey               string `json:"api_key"`
	AudioFormat          string `json:"audio_format"` // "pcm_s16le"
	SampleRate           int    `json:"sample_rate"`  // 48000 Hz (LiveKit default)
	NumChannels          int    `json:"num_channels"` // 1 (mono)
	EnablePartialResults bool   `json:"enable_partial_results"`
}

// Token is one recognised word or punctuation returned by Soniox.
type Token struct {
	Text    string `json:"text"`
	StartMs int64  `json:"start_ms"`
	EndMs   int64  `json:"end_ms"`
	IsFinal bool   `json:"is_final"`
}

// transcribeResponse is a single message received from Soniox.
type transcribeResponse struct {
	Tokens []Token `json:"tokens"`
	Error  string  `json:"error,omitempty"`
}

// ── Result type returned to the caller ────────────────────────────────────────

// Segment is a fully assembled final transcript segment ready
// to be published to Redis.
type Segment struct {
	Text      string
	StartedAt time.Time
	EndedAt   time.Time
}

// ── Client ────────────────────────────────────────────────────────────────────

// Client manages one Soniox WebSocket session per bot-per-participant.
type Client struct {
	apiKey string
}

func NewClient(apiKey string) *Client {
	return &Client{apiKey: apiKey}
}

// Stream opens a Soniox WebSocket session and processes audio until ctx is cancelled.
//
// audioIn  — receives raw PCM S16LE frames from the LiveKit track reader
// segmentOut — emits assembled final segments to the caller (redis publisher)
func (c *Client) Stream(
	ctx context.Context,
	audioIn <-chan []byte,
	segmentOut chan<- Segment,
) error {
	conn, _, err := websocket.Dial(ctx, sonioxWSURL, nil)
	if err != nil {
		return fmt.Errorf("soniox dial failed: %w", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "done")

	// ── Handshake: send config as first message ──────────────────────────
	startMsg := startRequest{
		APIKey:               c.apiKey,
		AudioFormat:          "pcm_s16le",
		SampleRate:           48000, // LiveKit's default sample rate
		NumChannels:          1,     // mono
		EnablePartialResults: false, // finals only — matches our pipeline design
	}
	if err := wsjson.Write(ctx, conn, startMsg); err != nil {
		return fmt.Errorf("soniox handshake failed: %w", err)
	}

	slog.Info("🎙️ soniox session started")

	var wg sync.WaitGroup

	// ── Goroutine 1: send audio frames ──────────────────────────────────
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			// Signal end-of-audio to Soniox with a zero-length binary message
			_ = conn.Write(ctx, websocket.MessageBinary, []byte{})
		}()

		for {
			select {
			case <-ctx.Done():
				return
			case frame, ok := <-audioIn:
				if !ok {
					return
				}
				if err := conn.Write(ctx, websocket.MessageBinary, frame); err != nil {
					slog.Error("failed to write audio frame to soniox", "error", err)
					return
				}
			}
		}
	}()

	// ── Goroutine 2: receive transcript tokens ───────────────────────────
	wg.Add(1)
	go func() {
		defer wg.Done()

		// pendingTokens accumulates tokens until a final token flushes them
		// into a complete Segment.
		var pendingTokens []Token

		for {
			// Read one response message
			_, reader, err := conn.Reader(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return // context cancelled — clean exit
				}
				if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
					return
				}
				slog.Error("soniox read error", "error", err)
				return
			}

			rawBytes, err := io.ReadAll(reader)
			if err != nil {
				slog.Error("failed to read soniox message body", "error", err)
				continue
			}

			var resp transcribeResponse
			if err := json.Unmarshal(rawBytes, &resp); err != nil {
				slog.Error("failed to unmarshal soniox response", "error", err)
				continue
			}

			if resp.Error != "" {
				slog.Error("soniox returned error", "error", resp.Error)
				continue
			}

			pendingTokens = append(pendingTokens, resp.Tokens...)

			// Check if any token in this batch is final — if so, flush
			hasFinal := false
			for _, t := range resp.Tokens {
				if t.IsFinal {
					hasFinal = true
					break
				}
			}

			if hasFinal && len(pendingTokens) > 0 {
				seg := assembleSegment(pendingTokens)
				pendingTokens = nil // reset buffer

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

// assembleSegment collapses a slice of tokens into a single Segment.
// StartedAt = first token's start_ms, EndedAt = last token's end_ms.
func assembleSegment(tokens []Token) Segment {
	var text string
	var startMs, endMs int64

	for i, t := range tokens {
		text += t.Text
		if i == 0 {
			startMs = t.StartMs
		}
		endMs = t.EndMs
	}

	epoch := time.UnixMilli(0)
	_ = epoch

	return Segment{
		Text:      text,
		StartedAt: time.UnixMilli(startMs),
		EndedAt:   time.UnixMilli(endMs),
	}
}

// Int16ToBytes converts a slice of int16 PCM samples to a byte slice (little-endian).
// Used when the LiveKit SDK gives us []int16 instead of []byte.
func Int16ToBytes(samples []int16) []byte {
	buf := make([]byte, len(samples)*2)
	for i, s := range samples {
		binary.LittleEndian.PutUint16(buf[i*2:], uint16(s))
	}
	return buf
}
