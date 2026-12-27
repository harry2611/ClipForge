-- +goose Up
CREATE TABLE jobs (
    clip_id       uuid PRIMARY KEY, -- one job per clip, so repeated events are ignored
    request       bytea       NOT NULL,
    state         text        NOT NULL DEFAULT 'queued'
                  CHECK (state IN ('queued', 'running', 'done', 'dead')),
    -- Counts claims, and doubles as the fencing token.
    attempt       integer     NOT NULL DEFAULT 0,
    run_at        timestamptz NOT NULL DEFAULT now(),
    lease_until   timestamptz,
    worker_id     text        NOT NULL DEFAULT '',
    last_error    text        NOT NULL DEFAULT '',
    output_prefix text        NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    CHECK ((state = 'running') = (lease_until IS NOT NULL))
);
CREATE INDEX jobs_queued ON jobs (run_at) WHERE state = 'queued';
CREATE INDEX jobs_leased ON jobs (lease_until) WHERE state = 'running';

-- +goose Down
DROP TABLE jobs;
