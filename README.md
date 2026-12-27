# ClipForge

A clips platform inspired by Twitch Clips: upload a video, pick a start and end,
and get a short clip in several renditions. Written in Go, with a React frontend.

**Status:** Phase 1 of 7. Auth and clip CRUD work. Uploads, transcoding, feeds
and the frontend are not built yet.

## Architecture

Solid lines exist today; dashed lines are planned.

```mermaid
flowchart LR
  web[React app] -.-> gw[api-gateway<br/>REST, JWT auth]
  gw -->|gRPC| clip[clip-service]
  gw --> gdb[(Postgres<br/>gateway)]
  clip --> cdb[(Postgres<br/>clips)]
  gw -.->|gRPC| up[upload-service]
  gw -.->|gRPC| feed[feed-service]
  up -.-> s3[(S3 / MinIO)]
  clip -.->|outbox| k{{Redpanda}}
  up -.->|outbox| k
  k -.-> worker[transcode-worker]
  worker -.-> s3
  k -.-> feed
  feed -.-> redis[(Redis)]
```

## Run it

You need Docker, Go 1.27 or later, and Python 3 for the smoke test.

```sh
make up      # Postgres on :5433, API on :8080
make smoke   # end-to-end check through the real services
make down    # stop, keeping data
```

## Develop

```sh
make test              # unit tests, no Docker
make test-integration  # adds Postgres-backed tests using testcontainers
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

Errors look like `{"error": {"code", "message", "request_id"}}`.

## Layout

```
proto/      gRPC contracts          gen/     generated Go code
pkg/        shared packages         deploy/  Dockerfile, database setup
services/   one Go module each      docs/    decision records
```

Decisions are recorded in [docs/adr](docs/adr).
