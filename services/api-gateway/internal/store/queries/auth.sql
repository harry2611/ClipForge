-- name: InsertUser :one
INSERT INTO users (id, email, display_name, password_hash)
VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: GetUserByEmail :one
SELECT * FROM users WHERE email = $1;

-- name: GetUser :one
SELECT * FROM users WHERE id = $1;

-- name: InsertRefreshToken :exec
INSERT INTO refresh_tokens (token_hash, family_id, user_id, expires_at)
VALUES ($1, $2, $3, $4);

-- name: LockRefreshToken :one
SELECT * FROM refresh_tokens WHERE token_hash = $1 FOR UPDATE;

-- name: MarkRefreshTokenUsed :exec
-- Keeps the first use, so that repeats cannot stretch the grace period.
UPDATE refresh_tokens SET used_at = coalesce(used_at, now()) WHERE token_hash = $1;

-- name: RevokeFamily :exec
UPDATE refresh_tokens SET revoked_at = now() WHERE family_id = $1 AND revoked_at IS NULL;

-- name: GetDisplayNames :many
SELECT id, display_name FROM users WHERE id = ANY(@ids::uuid[]);
