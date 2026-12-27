-- name: InsertUpload :one
INSERT INTO uploads (id, owner_id, filename, content_type, size_bytes, part_size, storage_key, multipart_id, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
RETURNING *;

-- name: GetUpload :one
SELECT * FROM uploads WHERE id = $1 AND owner_id = $2;

-- name: MarkCompleted :one
UPDATE uploads SET status = 'completed', completed_at = now()
WHERE id = $1 AND status = 'uploading'
RETURNING *;

-- name: MarkAborted :one
UPDATE uploads SET status = 'aborted'
WHERE id = $1 AND owner_id = $2 AND status = 'uploading'
RETURNING *;

-- name: ExpireUploads :execrows
UPDATE uploads SET status = 'aborted'
WHERE status = 'uploading' AND expires_at < now();

-- name: ListUncleaned :many
SELECT * FROM uploads WHERE status = 'aborted' AND cleaned_at IS NULL ORDER BY id LIMIT $1;

-- name: MarkCleaned :exec
UPDATE uploads SET cleaned_at = now() WHERE id = $1;
