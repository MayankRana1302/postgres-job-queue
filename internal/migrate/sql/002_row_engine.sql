-- Engine "row": one row per job (the conventional design).
-- id comes from jq_uid_seq so it is also the job's stable identity.
CREATE TABLE jq_jobs (
    id           bigint      PRIMARY KEY,
    kind         text        NOT NULL,
    payload      bytea       NOT NULL,
    state        text        NOT NULL DEFAULT 'ready'
                             CHECK (state IN ('ready', 'running')),
    attempt      int         NOT NULL DEFAULT 0,
    max_attempts int         NOT NULL,
    run_at       timestamptz NOT NULL DEFAULT now(),
    enqueued_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    locked_by    text,
    lease_until  timestamptz,
    last_error   text
) WITH (log_autovacuum_min_duration = 0);

-- Workers read this index from its low end to find the next job.
CREATE INDEX jq_jobs_ready_idx ON jq_jobs (run_at, id) WHERE state = 'ready';
-- Maintenance reads this one to find expired leases.
CREATE INDEX jq_jobs_lease_idx ON jq_jobs (lease_until) WHERE state = 'running';
