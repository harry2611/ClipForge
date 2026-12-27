-- +goose Up
-- version grows with every change to the row, which lets caches tell old copies
-- from new ones.
ALTER TABLE clips ADD COLUMN version bigint NOT NULL DEFAULT 1, ADD COLUMN ready_at timestamptz;
UPDATE clips SET ready_at = updated_at WHERE status = 'ready';

-- +goose Down
ALTER TABLE clips DROP COLUMN version, DROP COLUMN ready_at;
