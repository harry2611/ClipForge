# 9. A circuit breaker for each gRPC method

**Status:** accepted

## Context
When a service is slow or down, every caller waits for its timeout. Requests pile
up in the gateway, and the struggling service gets no rest.

## Decision
- Every gRPC client has a circuit breaker. If at least 10 calls were made in 10
  seconds and half of them failed, calls are refused at once for 5 seconds. Then
  one call is let through, and its result closes the circuit or keeps it open.
- Only "unavailable" and timeouts count as failures. "Not found" is an answer. A
  call that the caller gave up on counts for nothing.
- **Each method has its own circuit.** If Kafka is down, recording a view fails
  while reading the feed still works. One circuit for the whole of feed-service
  would have turned a small problem into an outage.
- It is written here, in about 100 lines, rather than taken from a library. The
  common ones have one circuit per object, and the rules about what counts would
  have to be written anyway.

## Consequences
- With a dead host, each method has to fail 10 times before it is protected.
- Each replica decides alone, so they may disagree for a few seconds.
- With little traffic a circuit never opens. Timeouts are the protection then.
- The gateway answers 503 while a circuit is open.
