CREATE TABLE IF NOT EXISTS tasks (
                                     id           BIGSERIAL PRIMARY KEY,
                                     record_id    UUID NOT NULL REFERENCES "Implants"("Id"),
    status       TEXT NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued','running','done','failed')),
    seed         INTEGER NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    token        INTEGER NOT NULL DEFAULT 0,
    lease_until  TIMESTAMPTZ,
    worker_id    TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ
    );

CREATE INDEX IF NOT EXISTS ix_tasks_status_created ON tasks (status, created_at);

CREATE TABLE IF NOT EXISTS task_results (
                                            task_id    BIGINT PRIMARY KEY REFERENCES tasks(id),
    token      INTEGER NOT NULL,
    worker_id  TEXT,
    result     JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );