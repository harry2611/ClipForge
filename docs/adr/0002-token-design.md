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
- A spent token still works for 10 seconds. Without that, reloading a page while
  it refreshed lost the new cookie and signed the user out.

## Consequences
- After logout, an access token still works for up to 15 minutes.
- A thief who replays a token within 10 seconds of its use is not noticed then,
  only when either copy is next used late.
- Tabs still take turns to refresh, using a browser-wide lock, so a slow tab does
  not send a token that another one spent long ago.
