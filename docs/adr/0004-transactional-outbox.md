# 4. Transactional outbox with a single active relay

**Status:** accepted

## Context
Completing an upload must change a row in Postgres and publish an event. No
transaction covers both. Publishing after the commit can lose the event in a
crash, and publishing before it can announce something that never happened.

## Decision
- The event is inserted into an `outbox` table in the same transaction as the
  change. A relay polls the table, publishes, and marks rows as published.
- Only one relay per database works at a time, using a transaction-scoped
  advisory lock. Other replicas are standbys.

## Alternatives
- **`FOR UPDATE SKIP LOCKED`** lets relays work in parallel, but a second relay
  can send a later event before the first has sent an earlier one for the same
  key.
- **Change data capture** (Debezium) avoids polling, at the price of another
  system to run.

## Consequences
- Delivery is at least once. A crash between publishing and committing repeats
  the event with the same ID, so consumers must ignore repeats.
- One relay limits throughput. Partitioning the lock by key would raise it.
- `seq` is assigned at insert, not commit, so two overlapping transactions can
  publish out of `seq` order. Events for one key stay in order as long as their
  transactions lock the same row first, as ours do.
- Published rows need pruning eventually.
