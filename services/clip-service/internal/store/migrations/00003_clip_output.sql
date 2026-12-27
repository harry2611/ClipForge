-- +goose Up
ALTER TABLE clips
    ADD COLUMN status_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN output_prefix  text   NOT NULL DEFAULT '',
    ADD COLUMN failure_reason text   NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE clips DROP COLUMN status_version, DROP COLUMN output_prefix, DROP COLUMN failure_reason;
