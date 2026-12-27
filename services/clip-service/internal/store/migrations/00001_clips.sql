-- +goose Up
CREATE TABLE clips (
    id              uuid PRIMARY KEY,
    owner_id        uuid        NOT NULL,
    video_id        uuid        NOT NULL,
    title           text        NOT NULL CHECK (char_length(title) BETWEEN 1 AND 120),
    start_ms        bigint      NOT NULL CHECK (start_ms >= 0),
    end_ms          bigint      NOT NULL,
    status          text        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'ready', 'failed')),
    visibility      text        NOT NULL CHECK (visibility IN ('public', 'unlisted')),
    idempotency_key text,
    request_hash    bytea       NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    deleted_at      timestamptz,
    CHECK (end_ms - start_ms BETWEEN 5000 AND 60000),
    -- NULL keys never conflict, so the key stays optional.
    UNIQUE (owner_id, idempotency_key)
);
CREATE INDEX clips_owner_page ON clips (owner_id, created_at DESC, id DESC) WHERE deleted_at IS NULL;

-- +goose Down
DROP TABLE clips;
