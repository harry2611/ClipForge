# 10. Scale workers on the length of the queue

**Status:** accepted

## Context
Transcoding load comes in bursts. Kubernetes can add workers by itself, but needs
a signal that says how many are needed.

## Decision
- [KEDA](https://keda.sh) counts jobs in Postgres that are running or due, and
  feeds that to a HorizontalPodAutoscaler. The target is two jobs per worker,
  which is how many a worker runs at once. The range is one to five workers.
- Running jobs are counted as well. If only waiting ones were, starting the last
  of them would look like having nothing to do, and busy workers would be removed.
- Workers are removed only after demand has been lower for a minute.

## Alternatives
- **CPU.** A worker with two jobs is busy whether 2 or 200 more are waiting, so
  the count would creep up in steps instead of jumping to what is needed.
- **Kafka lag.** Requests are copied into the job table at once, so the lag is
  always near zero.
- **Prometheus Adapter.** Works too, but then scaling depends on monitoring.

## Consequences
- KEDA is one more thing to install and upgrade.
- Kubernetes picks which workers to remove, and may pick a busy one. It gets 100
  seconds to finish. If that is not enough, the job is queued again.
