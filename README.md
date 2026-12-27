# ClipForge

Upload a video, drag a selection on a timeline, and share the clip. ClipForge is
a video-on-demand platform inspired by Twitch Clips, built as five Go services
and a React app.

It exists to work through the hard parts of a distributed system: moving large
files, doing slow work on machines that crash, keeping databases and events in
agreement, and ranking a feed that changes with every view.

![The clip editor, with a filmstrip and yellow trim handles](docs/images/editor.jpg)
![The feed of new clips](docs/images/feed.jpg)

**Status:** phases 1 to 5 of 7 are done, and everything described here works
locally. See the [roadmap](#roadmap) for what is missing.

- [Highlights](#highlights)
- [Quick start](#quick-start)
- [Architecture](#architecture)
- [How a clip is made](#how-a-clip-is-made)
- [What happens when things fail](#what-happens-when-things-fail)
- [How the feed works](#how-the-feed-works)
- [API](#api)
- [Configuration](#configuration)
- [Development](#development)
- [Security](#security)
- [Known limits](#known-limits)
- [Roadmap](#roadmap)

## Highlights

- **Resumable uploads.** Files of up to 2 GB go straight from the browser to
  object storage in 8 MB parts. After a dropped connection or a reload, only the
  missing parts are sent.
- **No lost events.** A database change and its event are saved in one
  transaction, then relayed to Kafka
  ([outbox](docs/adr/0004-transactional-outbox.md)).
- **Workers that can crash.** Workers hold jobs by lease and renew them with
  heartbeats. If one dies, another takes over, and a clip is still published only
  once ([leases](docs/adr/0005-kafka-events-and-postgres-leases.md)).
- **A trending feed without batch jobs.** Views lose half their weight every six
  hours, and clips nobody watches cost nothing to keep ranked
  ([ranking](docs/adr/0007-feed-ranking-and-cache.md)).
- **Rate limits shared by all replicas**, using an atomic token bucket in Redis
  ([limiter](docs/adr/0006-redis-token-bucket.md)).
- **Live status.** A clip turns from "Rendering" to "Ready" on screen by itself
  ([live updates](docs/adr/0008-live-updates-with-sse.md)).

## Quick start

You need Docker with about 4 GB of memory to spare.

```sh
git clone https://github.com/harry2611/ClipForge.git
cd ClipForge
make up
```

Then open <http://localhost:3000>, sign up, and upload a video of at least five
seconds. The first build takes a few minutes.

| Address | What |
|---|---|
| <http://localhost:3000> | The app |
| <http://localhost:8080> | The API |
| <http://localhost:9001> | MinIO console (`dev` / `devsecret123`) |
| `localhost:5433` | Postgres (`postgres` / `dev`) |
| `localhost:19092` | Kafka |

`make down` stops everything and keeps your data. To delete the data as well, run
`docker compose down -v`.

## Architecture

```mermaid
flowchart LR
  web[React app] -->|REST, live events| gw[api-gateway]
  web -->|video parts, playback| s3[(Object storage)]
  gw -->|gRPC| clip[clip-service]
  gw -->|gRPC| up[upload-service]
  gw -->|gRPC| feed[feed-service]
  clip -->|gRPC| up
  feed -->|gRPC| clip
  gw --> redis[(Redis)]
  feed --> redis
  gw --> pg1[(gateway DB)]
  clip --> pg2[(clips DB)]
  up --> pg3[(uploads DB)]
  up --> s3
  clip <--> k{{Kafka}}
  up --> k
  feed <--> k
  k --> gw
  k <--> worker[transcode-worker]
  worker --> pg4[(transcode DB)]
  worker --> s3
```

| Service | Job | Owns |
|---|---|---|
| **api-gateway** | REST API, sign-in, rate limits, live events | users, sessions |
| **upload-service** | multipart uploads, cleanup of abandoned ones | uploads |
| **clip-service** | clip details, ownership, status | clips |
| **transcode-worker** | cuts and transcodes with ffmpeg | jobs |
| **feed-service** | trending and recent feeds, view counts | rankings, in Redis |

Services never read each other's databases. They ask over gRPC when they need an
answer now, and publish events when something has happened.

| Topic | From | To | Meaning |
|---|---|---|---|
| `upload.completed` | upload-service | nobody yet | a source video is ready |
| `clip.requested` | clip-service | transcode-worker | render this clip |
| `clip.status` | transcode-worker | clip-service | rendering started, finished or failed |
| `clip.changed` | clip-service | feed-service, api-gateway | details or visibility changed |
| `view.recorded` | feed-service | feed-service | someone watched a clip |

Each topic has a dead-letter topic with `.dlq` added to its name. Redpanda stands
in for Kafka locally, and MinIO for S3.

**Built with:** Go, chi, pgx, sqlc, franz-go, go-redis, gRPC, Postgres, Redis,
ffmpeg, React, TypeScript, TanStack Query, Tailwind and hls.js.

## How a clip is made

```mermaid
sequenceDiagram
  autonumber
  participant B as Browser
  participant G as api-gateway
  participant U as upload-service
  participant S as Object storage
  participant C as clip-service
  participant K as Kafka
  participant W as transcode-worker

  B->>G: start upload (name, size)
  G->>U: CreateUpload
  U-->>B: upload ID, part size
  loop each part, three at a time
    B->>G: URL for part n
    G-->>B: signed URL
    B->>S: PUT part n
  end
  B->>G: complete
  G->>U: CompleteUpload
  U->>S: join parts
  B->>G: create clip (start, end)
  G->>C: CreateClip
  C->>U: is this video finished, and theirs?
  C->>C: save clip and event together
  C-->>B: clip, pending
  C->>K: clip.requested
  K->>W: save as a job
  W->>S: read only the needed part
  W->>W: make 360p and 720p HLS
  W->>S: store renditions
  W->>K: clip.status = ready
  K->>C: update clip
  C->>K: clip.changed
  K->>G: tell the owner's browser
  G-->>B: reload the list
```

Each rendition is split into four-second segments, with keyframes at the same
times in both, so the player can switch quality without a jump. Sources smaller
than a rendition are not enlarged.

## What happens when things fail

Kafka delivers events *at least once*, so a repeat is normal and must do no harm.
"Exactly once" here describes the result, not the work: a clip may be transcoded
twice, but it is published once.

| Failure | What happens |
|---|---|
| The browser loses its connection mid-upload | Parts are retried with growing waits. After a reload, choosing the same file continues the upload. |
| A user clicks "Create clip" twice, or retries after a timeout | The idempotency key returns the first clip again. |
| A service dies after saving, before publishing | The event is in the outbox and is sent after the restart. |
| Kafka is down | Changes are still saved. Events wait in the outbox. Views are refused, and may be sent again. |
| A worker is killed mid-transcode | Its lease runs out after 30 seconds and another worker starts over. |
| A stalled worker wakes up after losing its job | Every claim has an attempt number. Its old one matches nothing, so it cannot publish, and it deletes its files. |
| Transcoding keeps failing | It is retried with exponential backoff and jitter. After five attempts the clip is marked failed and the request goes to the dead-letter topic. |
| The file is not a video | It fails at once, with a reason the user can read. |
| Redis is down | The feed answers 503. Everything else works, without rate limits. |
| A reload interrupts a session refresh | The old refresh token still works for 10 seconds, so the user stays signed in. |

You can try the most interesting one while a clip is rendering:

```sh
docker compose up -d --scale transcode-worker=2
docker kill clipforge-transcode-worker-1
```

## How the feed works

**Ranking.** A view's weight halves every six hours. Instead of shrinking every
score as time passes, new views count for more: a view at time *t* adds
`2^(t / half-life)`. All scores age at the same rate, so the order is always
right and only clips being watched are written to. Those weights would overflow a
float within months, so their logarithm is stored.

**Paging.** Scores move while people scroll. The first page of the trending feed
picks a snapshot, renewed every 30 seconds, and later pages stay on it.

**Caching.** Clip details are read from Redis, then from clip-service. A change
event removes the cached copy. Clips carry a version, which stops a slow reader
from putting an old copy back just after a change.

**Counting.** A viewer counts once per clip per hour, after three seconds of
playback. Viewers are stored as keyed hashes, not as addresses.

## API

All paths start with `/v1`. Send the access token as `Authorization: Bearer …`.

| Method | Path | Sign-in | Notes |
|---|---|---|---|
| POST | `/auth/signup`, `/auth/login` | no | returns an access token and sets the refresh cookie |
| POST | `/auth/refresh`, `/auth/logout` | cookie | |
| GET | `/me` | yes | |
| POST | `/uploads` | yes | returns the part size and count |
| GET | `/uploads/{id}` | yes | lists stored parts, for resuming |
| POST | `/uploads/{id}/parts` | yes | signed URLs for up to 32 parts |
| POST | `/uploads/{id}/complete` | yes | safe to repeat |
| GET | `/uploads/{id}/source` | yes | short-lived URL to watch the original |
| DELETE | `/uploads/{id}` | yes | cancels an unfinished upload |
| POST | `/clips` | yes | accepts an `Idempotency-Key` header |
| GET | `/clips` | yes | your clips, newest first |
| GET | `/clips/{id}` | optional | unfinished clips are visible only to their owner |
| PATCH | `/clips/{id}` | yes | title and visibility |
| DELETE | `/clips/{id}` | yes | |
| POST | `/clips/{id}/views` | optional | |
| GET | `/feed/trending`, `/feed/recent` | optional | |
| GET | `/events` | yes | stream of changes to your clips |

Lists take `limit` and `cursor`. Pass `next_cursor` back until it is empty.

```sh
curl -s localhost:8080/v1/clips \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"video_id": "…", "title": "Match point", "start_ms": 5000, "end_ms": 20000, "visibility": "public"}'
```

Errors all have the same shape. The request ID also appears in the logs of every
service that handled the request.

```json
{"error": {"code": "invalid_argument", "message": "clip must be between 5 and 60 seconds long", "request_id": "3SSINFPMJACLEZPCATNJTZP4EL"}}
```

## Configuration

Services read environment variables and refuse to start if one is missing or
malformed. `docker-compose.yml` has a working set.

| Variable | Used by | Default | |
|---|---|---|---|
| `DATABASE_URL` | all but feed | required | |
| `REDIS_URL` | gateway, feed | required | |
| `KAFKA_BROKERS` | all | required | comma-separated |
| `JWT_SECRET` | gateway | required | at least 32 bytes |
| `MEDIA_BASE_URL` | gateway | required | where browsers fetch finished clips |
| `S3_BUCKET` | upload, worker | required | credentials are read the standard AWS way |
| `S3_ENDPOINT` | upload, worker | AWS | set for other S3-compatible storage |
| `S3_PUBLIC_ENDPOINT` | upload | `S3_ENDPOINT` | the storage address that browsers use |
| `SECURE_COOKIE` | gateway | `true` | turn off only for plain HTTP on localhost |
| `CLIENT_IP_HEADER` | gateway | none | header in which your proxy sets the client address |
| `ACCESS_TOKEN_TTL`, `REFRESH_TOKEN_TTL` | gateway | `15m`, `720h` | |
| `TRENDING_HALF_LIFE` | feed | `6h` | |
| `WORKER_CONCURRENCY` | worker | `2` | clips rendered at once |
| `LEASE_DURATION` | worker | `30s` | shorter means faster recovery and more heartbeats |
| `MAX_ATTEMPTS` | worker | `5` | |
| `JOB_TIMEOUT` | worker | `10m` | |
| `JANITOR_INTERVAL` | upload | `5m` | how often abandoned uploads are cleaned up |
| `SHUTDOWN_TIMEOUT` | all | `15s`, worker `90s` | time to finish running work |

`S3_CREATE_BUCKET` and `KAFKA_CREATE_TOPICS` create what is missing at startup.
They are meant for local use.

## Development

You need Go 1.27, Node 22, pnpm, ffmpeg and golangci-lint. Changing `.proto` or
`.sql` files also needs buf and sqlc.

| Command | |
|---|---|
| `make test` | Go unit tests, without Docker |
| `make test-integration` | adds tests against real Postgres, Redis, Kafka and storage |
| `make test-web` | frontend lint, unit tests, type check and build |
| `make smoke` | the API from sign-up to playback, against the running stack |
| `make e2e` | the same journey in Chrome, including a paused upload |
| `make lint` | Go lint |
| `make tools gen` | regenerate gRPC and SQL code |

For work on the frontend, run `make up`, then `pnpm dev` in `web/`. It serves the
app on port 5173 and passes API calls to the running stack.

Integration tests start throwaway containers, so they need Docker but not the
running stack. The tests aim at what is easy to get wrong: 16 workers racing for
one job, a crash between two steps, events that arrive twice or out of order, and
a cache write that races with a change.

```
proto/      gRPC and event contracts     gen/     code generated from them
pkg/        packages shared by services  deploy/  Dockerfiles, database setup
services/   one Go module per service    docs/    decision records
web/        the React app                scripts/ smoke test
```

### Decisions

Each record says what was chosen, what was not, and what it costs.

1. [Users live in the gateway](docs/adr/0001-users-live-in-the-gateway.md)
2. [Access and refresh tokens](docs/adr/0002-token-design.md)
3. [Browsers upload straight to storage](docs/adr/0003-direct-multipart-uploads.md)
4. [Transactional outbox](docs/adr/0004-transactional-outbox.md)
5. [Kafka for events, Postgres for leases](docs/adr/0005-kafka-events-and-postgres-leases.md)
6. [Token bucket in Redis](docs/adr/0006-redis-token-bucket.md)
7. [Feed ranking and cache](docs/adr/0007-feed-ranking-and-cache.md)
8. [Live updates with SSE](docs/adr/0008-live-updates-with-sse.md)

## Security

- Passwords are hashed with argon2id. A login for an unknown address takes as
  long as a real one, so timing does not reveal who has an account.
- The refresh token is in an `HttpOnly`, `SameSite=Strict` cookie, and the access
  token is kept in memory.
- Someone else's clip or upload is reported as missing, not as forbidden.
- Uploads are untrusted. ffmpeg is told which format to expect, so a playlist
  disguised as an MP4 cannot make it open other files or addresses.
- Each upload URL is signed for one part of an exact size.
- Source videos are private. Finished clips can be read by anyone with the link.

Calls between services are not encrypted or authenticated, so the services must
run on a private network. The credentials in this repository are for local use
only.

## Known limits

- After signing out, an access token keeps working until it expires, up to 15
  minutes later.
- An attempt that crashes can leave unused files in storage. Nothing removes them
  yet, nor the files of deleted clips.
- Redis holds the only copy of view totals.
- There is no page listing past uploads. "Cut another clip" on a clip leads back
  to its video.
- Some MOV and MKV files cannot be previewed by browsers. They can still be
  clipped by typing the times.

## Roadmap

- [x] **1. Foundation:** sign-in, clip CRUD
- [x] **2. Uploads:** multipart, resumable, outbox
- [x] **3. Processing:** Kafka, leases, transcoding to HLS
- [x] **4. Feed:** ranking, cache, rate limits
- [x] **5. Frontend:** upload, editor, dashboard, feed, playback
- [ ] **6. Operations:** tracing, metrics, dashboards with SLOs, circuit breaker,
  CI, Kubernetes, runbook
- [ ] **7. Proof:** load and chaos tests, with measured latency, throughput and
  recovery time
