-- +goose Up
CREATE TABLE uploads (
    id           uuid PRIMARY KEY,
    owner_id     uuid        NOT NULL,
    filename     text        NOT NULL,
    content_type text        NOT NULL,
    size_bytes   bigint      NOT NULL CHECK (size_bytes > 0),
    part_size    bigint      NOT NULL CHECK (part_size > 0),
    storage_key  text        NOT NULL UNIQUE,
    multipart_id text        NOT NULL,
    status       text        NOT NULL DEFAULT 'uploading'
                 CHECK (status IN ('uploading', 'completed', 'aborted')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL,
    completed_at timestamptz,
    -- When an aborted upload's data was removed from storage.
    cleaned_at   timestamptz
);
CREATE INDEX uploads_expiring ON uploads (expires_at) WHERE status = 'uploading';
CREATE INDEX uploads_uncleaned ON uploads (id) WHERE status = 'aborted' AND cleaned_at IS NULL;

-- +goose Down
DROP TABLE uploads;
