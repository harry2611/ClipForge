-- +goose Up
-- Links work done later to the request that caused it.
ALTER TABLE outbox ADD COLUMN traceparent text NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN traceparent text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE jobs DROP COLUMN traceparent;
ALTER TABLE outbox DROP COLUMN traceparent;
