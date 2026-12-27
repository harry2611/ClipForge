# 11. Prometheus metrics, OpenTelemetry traces, and SLO alerts

**Status:** accepted

## Decision
- **Metrics** use the Prometheus client and are served on a separate private port.
  Labels hold route patterns and method names, never IDs, so the number of time
  series stays bounded.
- **Traces** use OpenTelemetry and go straight to Jaeger, which accepts that
  format. A collector in between would only be worth it with several backends.
- **Traces cross the queues.** The trace context is stored in the outbox and job
  tables and in Kafka headers. One trace shows a clip from the click to the feed,
  even if a worker crashed on the way.
- **Alerts** follow the error budget. There are objectives for success rate,
  response time, and time until a clip is ready. An alert fires when the budget is
  being spent too fast, checked over a long and a short window. A few more alerts
  watch causes that users do not notice at first, such as a stuck outbox.
- The alert rules have unit tests, which run in CI.

## Consequences
- The queue gauges run a small query on every scrape, in every replica.
- The objectives are starting points, not promises based on measurements.
- By default every request is traced. Under real load, set `OTEL_TRACES_SAMPLER`.
- With very little traffic, a few failures are enough to set off an alert.
