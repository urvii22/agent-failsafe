CREATE TABLE IF NOT EXISTS runs (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    goal        text NOT NULL,
    status      text NOT NULL DEFAULT 'running' CHECK (status IN
                ('running','completed','undoing','undone','needs_attention')),
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS actions (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    seq         bigserial,
    run_id      uuid NOT NULL REFERENCES runs(id),
    step        text NOT NULL,
    tool        text NOT NULL,
    args        jsonb NOT NULL,
    status      text NOT NULL CHECK (status IN
                ('pending','awaiting_approval','approved','executing','done','failed',
                 'unknown','rejected','skipped','undone')),
    attempts    int NOT NULL DEFAULT 0,   -- >0 means the outside world may have changed
    fence       int NOT NULL DEFAULT 0,   -- bumped on every claim; stale workers cannot write
    lease_until timestamptz,
    result      jsonb,
    error       text,
    UNIQUE (run_id, step)
);
CREATE TABLE IF NOT EXISTS events (
    id        bigserial PRIMARY KEY,
    run_id    uuid NOT NULL REFERENCES runs(id),
    step      text,
    kind      text NOT NULL,
    detail    text,
    at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS actions_open ON actions (lease_until) WHERE status IN ('executing','approved');
CREATE INDEX IF NOT EXISTS events_run ON events (run_id, id);
