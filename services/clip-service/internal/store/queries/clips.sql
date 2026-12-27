-- name: InsertClip :one
INSERT INTO clips (id, owner_id, video_id, title, start_ms, end_ms, visibility, idempotency_key, request_hash)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (owner_id, idempotency_key) DO NOTHING
RETURNING *;

-- name: GetClipByKey :one
SELECT * FROM clips WHERE owner_id = $1 AND idempotency_key = $2;

-- name: GetClip :one
SELECT * FROM clips WHERE id = $1 AND deleted_at IS NULL;

-- name: ListClips :many
SELECT * FROM clips
WHERE owner_id = @owner_id AND deleted_at IS NULL
  AND (created_at, id) < (@before_time::timestamptz, @before_id::uuid)
ORDER BY created_at DESC, id DESC
LIMIT @max_rows;

-- name: UpdateClip :one
UPDATE clips
SET title = coalesce(sqlc.narg(title), title),
    visibility = coalesce(sqlc.narg(visibility), visibility),
    version = version + 1, updated_at = now()
WHERE id = @id AND owner_id = @owner_id AND deleted_at IS NULL
RETURNING *;

-- name: ApplyStatus :one
UPDATE clips
SET status = @status, status_version = @version, output_prefix = @output_prefix,
    failure_reason = @failure_reason, version = version + 1, updated_at = now(),
    ready_at = CASE WHEN @status = 'ready' THEN coalesce(ready_at, now()) ELSE ready_at END
WHERE id = @id AND status_version < @version
RETURNING *;

-- name: DeleteClip :one
UPDATE clips SET deleted_at = now(), version = version + 1, updated_at = now()
WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL
RETURNING *;

-- name: GetClips :many
SELECT * FROM clips WHERE id = ANY(@ids::uuid[]) AND deleted_at IS NULL;
