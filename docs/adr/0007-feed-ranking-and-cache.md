# 7. Feeds from events, ranked in Redis

**Status:** accepted

## Context
The trending feed should favor clips being watched now. It is read far more than
anything else, and scores change with every view.

## Decision
- Feed-service builds its rankings from `clip.changed` and `view.recorded`.
- A view's weight halves every six hours. Scores use **forward decay**: new views
  count for more instead of old ones shrinking, so idle clips never need an
  update. Scores are stored as logarithms, because the weights grow without end.
- Trending pages come from a snapshot taken every 30 seconds. The cursor names
  its snapshot, so pages do not shift while scores move.
- Clip details are cache-aside: read Redis, then ask clip-service for the rest.
  A change event drops the entry. Clips carry a version, and a copy older than
  the latest known change is not cached, which closes the race between a slow
  reader and an invalidation.
- A viewer counts once per clip per hour, and a repeated event counts once.

## Consequences
- Views and changes take a moment to show, and trending up to 30 seconds more.
- The trending feed stops at 500 clips.
- Redis is the only copy of view totals. It persists to disk, but a lost volume
  loses any views older than Kafka's retention.
- Viewers without an account are told apart by address and browser, so people
  sharing both count as one.
