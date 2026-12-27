# 6. Rate limiting with a token bucket in Redis

**Status:** accepted

## Context
The gateway runs as several replicas. Limits kept in each one's memory would
multiply with the number of replicas and reset whenever one restarts.

## Decision
- One token bucket per user, or per client address for anonymous requests, kept
  in Redis. IPv6 addresses are grouped by /64.
- A Lua script refills and takes a token in one atomic step. It uses Redis's
  clock, so replicas need not agree on the time.
- Login and signup share a stricter bucket: bursts of 10, then 10 a minute.
- If Redis fails or takes over 100 ms, requests are let through.

## Alternatives
- **Fixed windows** are simpler, but allow twice the limit across a boundary.
- **Sliding logs** are exact, but store every request.
- **Postgres** would add a write to the main database for every request.

## Consequences
- Each request costs one Redis round trip.
- While Redis is down there is no limit on password guessing, apart from the
  gateway's cap on concurrent password hashing.
- Behind a proxy, `CLIENT_IP_HEADER` must name a header that the proxy always
  overwrites. Otherwise all anonymous users share a bucket, or can forge one.
