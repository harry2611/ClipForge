# 5. Kafka carries events, Postgres holds job leases

**Status:** accepted

## Context
Creating a clip must start a transcode that can take minutes, on a worker that
may crash. Other services, such as the feed, will want the same events.

## Decision
- Services publish events to Kafka (Redpanda locally), keyed by clip ID so that
  each clip's events stay in order.
- The worker does not transcode inside its Kafka consumer. It saves each
  `ClipRequested` as a row in `jobs`, commits the offset, and moves on.
- Worker goroutines claim rows for a limited time and renew that lease with
  heartbeats. An expired lease lets another worker take the job.
- Each claim increases `attempt`, which fences off stale workers: they cannot
  finish a job, and each attempt writes to its own storage path.
- Status goes back to clip-service as versioned events, so repeats and late
  arrivals are ignored.

## Alternatives
- **Transcoding in the consumer.** A long job holds up its partition and can
  exceed the group's timeout, which triggers a rebalance and duplicate work.
  Parallelism is also capped by the number of partitions.
- **Postgres alone.** Simpler, and enough for one consumer. Kafka earns its place
  by letting several services read and replay the same events independently.

## Consequences
- A transcode may run more than once, but only one result is ever published.
- Recovery from a crash takes up to one lease, 30 seconds by default.
- A crashed attempt can leave unused files in storage. Nothing removes them yet.
