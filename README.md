# ClipForge

A clips platform inspired by Twitch Clips: upload a video, pick a start and end,
and get a short clip in several renditions. Written in Go, with a React frontend.

**Status:** Phase 4 of 7. Auth, resumable uploads, clip CRUD, transcoding to HLS,
trending and recent feeds, and rate limiting work end to end. The frontend is not
built yet.

## Architecture

Solid lines exist today; dashed lines are planned.

```mermaid
flowchart LR
  web[React app] -.-> gw[api-gateway<br/>REST, JWT auth]
  gw -->|gRPC| clip[clip-service]
  gw --> gdb[(Postgres<br/>gateway)]
  clip --> cdb[(Postgres<br/>clips)]
  gw -->|gRPC| up[upload-service]
  clip -->|gRPC| up
  up --> udb[(Postgres<br/>uploads)]
  web -.->|presigned PUT| s3
  gw -->|gRPC| feed[feed-service]
  gw -->|rate limits| redis[(Redis)]
  feed -->|gRPC| clip
  up --> s3[(S3 / MinIO)]
  clip <-->|outbox, status| k{{Redpanda}}
  up -->|outbox| k
  k <-->|requests, status| worker[transcode-worker]
  worker --> s3
  worker --> jdb[(Postgres<br/>transcode)]
  k <-->|changes, views| feed
  feed --> redis
```

## Run it

You need Docker, Go 1.27 or later, and Python 3 and ffmpeg for the
smoke test.

```sh
make up      # API on :8080, Postgres on :5433, MinIO on :9000 (console :9001)
make smoke   # end-to-end check through the real services
make down    # stop, keeping data
```

## Develop

```sh
make test              # unit tests, no Docker
make test-integration  # adds tests against real dependencies using testcontainers;
                       # needs ffmpeg
make lint              # needs golangci-lint
make tools gen         # after changing .proto or .sql files; needs buf and sqlc
```

## API

| Method | Path | Auth | Notes |
|---|---|---|---|
| POST | `/v1/auth/signup`, `/v1/auth/login` | none | returns an access token, sets the refresh cookie |
| POST | `/v1/auth/refresh`, `/v1/auth/logout` | cookie | refresh tokens work once |
| GET | `/v1/me` | bearer | |
| POST | `/v1/clips` | bearer | honors `Idempotency-Key` |
| GET | `/v1/clips?limit=&cursor=` | bearer | your clips, newest first |
| GET | `/v1/clips/{id}` | optional | only the owner sees clips that are not ready |
| PATCH, DELETE | `/v1/clips/{id}` | bearer | title and visibility can change; the time range cannot |
| GET | `/v1/feed/trending`, `/v1/feed/recent` | optional | `limit` and `cursor`; follow `next_cursor` until it is empty |
| POST | `/v1/clips/{id}/views` | optional | counts once per viewer per hour |
| POST | `/v1/uploads` | bearer | starts an upload; returns the part size and count |
| GET | `/v1/uploads/{id}` | bearer | lists stored parts, for resuming |
| POST | `/v1/uploads/{id}/parts` | bearer | presigned PUT URLs for up to 32 parts |
| POST | `/v1/uploads/{id}/complete` | bearer | safe to retry; the ID is then a `video_id` |
| DELETE | `/v1/uploads/{id}` | bearer | aborts and removes the data |

Requests over the limit get `429` with `Retry-After`. Errors look like
`{"error": {"code", "message", "request_id"}}`.

## Layout

```
proto/      gRPC contracts          gen/     generated Go code
pkg/        shared packages         deploy/  Dockerfile, database setup
services/   one Go module each      docs/    decision records
```

Decisions are recorded in [docs/adr](docs/adr).
