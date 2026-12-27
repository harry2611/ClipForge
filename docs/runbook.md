# Runbook

What to do when an alert fires. Commands are for the local Compose stack. On
Kubernetes, use `kubectl -n clipforge logs deployment/<service>` and the like.

**Start here**

1. Open the [dashboard](http://localhost:3001) and see which row looks wrong.
2. Did something change? A deployment is the most likely cause. Roll it back
   first and find out why later:
   `kubectl -n clipforge rollout undo deployment/<service>`.
3. Find a failing request in the logs and follow its trace:

```sh
docker compose logs --no-log-prefix api-gateway | grep '"level":"ERROR"' | tail -5
```

Open `http://localhost:16686/trace/<trace_id>`. For a problem that a user reports,
search the logs for the `request_id` in the error they got.

For the commands below:

```sh
sql() { docker compose exec postgres psql -U postgres -d "$1" -c "$2"; }
```

## ApiErrors
**API requests fail with a 5xx status.** The "Routes" table shows which ones.

- One route only: look at the service behind it, and at its trace.
- `503` everywhere: a service or its database is down. See [ServiceDown](#servicedown)
  and [CircuitOpen](#circuitopen).
- Only sign-in fails: the gateway cannot reach Postgres. Other routes do not
  need it.

## ApiSlow
**More requests than allowed take over 300 ms.** Compare "Response time" with "RPC
time" to see whether the gateway or a service is slow. Then profile that service.
On Kubernetes, `kubectl port-forward` makes port 9100 reachable:

```sh
go tool pprof 'http://localhost:9100/debug/pprof/profile?seconds=10'
```

Slow sign-ins alone usually mean many at once: hashing passwords is costly on
purpose.

## ClipsSlow
**Clips take over a minute to be ready.** In "Jobs", see whether jobs are waiting.

- Waiting: there are too few workers. See [QueueBacklog](#queuebacklog).
- Not waiting: look for retries and lost leases, then at a slow clip's trace. Its
  `encode` and `upload` spans show where the time goes.

## ServiceDown
**No replica of a service answers.**

```sh
docker compose ps -a
docker compose logs --tail 50 <service>
```

A service that exits at once usually says why in its last line, such as a missing
setting or a database it cannot reach. Nothing is lost meanwhile: events and jobs
wait until it is back.

## OutboxStuck
**Changes are saved, but their events are not published.** New clips stay
"Waiting to render", and the feed is out of date.

1. Check Kafka: `docker compose exec redpanda rpk cluster health`.
2. Look for `outbox relay` errors in the service's logs.
3. If neither shows anything, see whether a session has held the relay's lock for
   minutes. A relay that is waiting for Kafka holds it for up to about 10 seconds:

```sh
sql clips "SELECT pid, state, now() - xact_start AS open_for, query FROM pg_stat_activity
           JOIN pg_locks USING (pid) WHERE locktype = 'advisory' AND granted"
```

The events are sent in order once the cause is gone. **Do not delete or mark rows
to clear the alert:** that loses events for good.

## QueueBacklog
**A clip has been waiting for over five minutes.**

1. More workers, if they are all busy: `docker compose up -d --scale transcode-worker=4`.
   Kubernetes does this by itself up to `maxReplicaCount`. Check
   `kubectl -n clipforge get hpa` for errors.
2. If workers are idle, look for `claim` errors in their logs.

## DeadLetters
**Work was given up on.** Either a clip failed five times, or a consumer got an
event it cannot read. Files that are not videos do not cause this alert.

```sh
sql transcode "SELECT clip_id, attempt, finished_at, last_error FROM jobs
               WHERE state = 'dead' ORDER BY finished_at DESC LIMIT 10"
```

Unreadable events are in the topic's `.dlq`, with the reason in a header:

```sh
docker compose exec redpanda rpk topic consume clip.status.dlq --num 5
```

Fix the cause first. The owner can then create the clip again. A failed clip
cannot be restarted in place: its status is final.

## CircuitOpen
**A service has stopped calling a method that kept failing.** This is protection,
not the fault itself. The alert names the caller and the method, so look at the
service that answers it, and at what that method needs: `CompleteUpload` needs
storage, and `RecordView` needs Kafka. The circuit closes by itself within about
five seconds of recovery.

## RateLimiterBypassed
**Redis does not answer, so requests are not limited.** The feed is down as well.
Get Redis back first. Until then sign-in is open to password guessing, so if there
are signs of that, block the addresses at the proxy.

## Planned work

- **Restart or upgrade anything:** services finish running requests first, and
  workers their jobs. Migrations run at startup, one replica at a time.
- **Lose Redis data:** feeds start empty, and view totals are lost. Rankings fill
  up again as people watch. To put clips back sooner, reset the offsets of the
  `feed-clips` consumer group while feed-service is stopped. That brings back what
  Kafka still keeps.
- **Change `JWT_SECRET`:** access tokens stop working at once, but browsers get
  new ones by themselves. Nobody has to sign in again.
