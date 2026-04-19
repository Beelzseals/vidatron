# Oktatron mini

A real-time transcription platform built on LiveKit (WebRTC). A Go bot joins rooms, captures per-participant audio, transcribes it via Soniox, and publishes segments to Redis Streams. A NestJS GraphQL API consumes those streams, persists segments to PostgreSQL, and serves data to a Next.js frontend.

---

## Architecture

```
LiveKit Room
    │
    ▼
Go Bot (audio capture)
    │  Opus RTP → PCM → Soniox WebSocket
    ▼
Redis Streams  (transcriptions:{roomID})
    │
    ▼
NestJS API  (GraphQL + Redis consumer + PostgreSQL)
    │
    ▼
Next.js Frontend  (room page + real-time transcript UI)
```

---

## Go Bot

The most complete service. Entry point: `go-bot/cmd/main.go`.

**HTTP Endpoints**
- `GET  /health` — liveness probe
- `GET  /livekit/token?roomName=&identity=` — generates a signed LiveKit JWT (2-hour TTL)
- `POST /livekit/webhook` — receives LiveKit room events

## Local Development

Redis is the only containerised dependency currently in `docker-compose.yml`. PostgreSQL is expected to be an external managed instance (e.g. Neon). The API and Go Bot run locally.

```bash
# Start Redis
docker compose up -d redis

# Go Bot
cd go-bot
cp .env.example .env   # fill in required vars
go run ./cmd/main.go

# API
cd api
cp .env.example .env   # fill in required vars
npm install
npm run start:dev

# Frontend
cd frontend
npm install
npm run dev
```

---

## Roadmap

- [ ] NestJS GraphQL schema + resolvers (rooms, segments)
- [ ] Redis Stream consumer → PostgreSQL persistence
- [ ] Next.js room page with LiveKit Web SDK
- [ ] Real-time transcript display via GraphQL subscriptions
- [ ] Authentication and room access control
- [ ] PostgreSQL service in docker-compose
- [ ] Go Bot and API containers in docker-compose
" 
