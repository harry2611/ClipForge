# 1. Users and sessions live in the gateway

**Status:** accepted

## Context
Something must own users and refresh tokens. The options were a separate
auth service, clip-service, or the gateway.

## Decision
The gateway owns them, in its own database. Other services receive a user ID
that the gateway has already authenticated and never see credentials.

## Consequences
- Login needs no extra network hop, and there is one less service to run.
- The gateway is stateful, though replicas share state through Postgres.
- Internal services trust the caller, so they must not be reachable from outside.
- The code sits in `internal/auth`, so it can become a service if another
  client ever needs it.
