# 2. Short JWT access tokens and rotating refresh tokens

**Status:** accepted

## Context
Checking a session in the database on every request is simple but adds a query
each time. Pure JWTs avoid that but cannot be revoked.

## Decision
- Access tokens are HS256 JWTs that last 15 minutes. Only the gateway signs and
  verifies them, so a shared secret is enough.
- Refresh tokens are random, stored as SHA-256 hashes, and work once. They
  travel in an `HttpOnly`, `SameSite=Strict` cookie.
- Tokens from one login form a family. Reusing a spent token revokes the family,
  because either the user or a thief is holding a stale copy.

## Consequences
- After logout, an access token still works for up to 15 minutes.
- Two tabs refreshing at once look like reuse and end the session. The frontend
  must therefore share a single refresh between tabs.
