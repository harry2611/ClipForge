# 8. Live clip status with server-sent events

**Status:** accepted

## Context
"My clips" should show a clip becoming ready without a reload. The gateway runs
as several replicas, and a browser may be connected to any of them.

## Decision
- The gateway streams updates as server-sent events. Data only flows one way, so
  a WebSocket would add a second protocol for nothing.
- Each replica reads every `clip.changed` event directly, without a consumer
  group, and passes on those whose owner is connected to it.
- An event only says that something changed. The browser then reloads its list
  through the normal API, and does the same on every reconnect, so a missed event
  cannot leave the page wrong for long.
- The browser reads the stream with `fetch`, because `EventSource` cannot send an
  `Authorization` header and tokens in URLs end up in logs.

## Consequences
- Replicas need no shared state, but each reads the whole topic. If that ever
  became too much, routing by user through Redis would be the next step.
- A browser that reads too slowly is disconnected rather than slowing others.
- Streams end after 10 minutes, so that the token is checked again.
