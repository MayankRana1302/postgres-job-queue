-- Legacy jobs table for the standalone workload probes. Not used by jq migrations.
CREATE TABLE jobs (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    state       text        NOT NULL DEFAULT 'ready'
                            CHECK (state IN ('ready', 'running')),
    run_at      timestamptz NOT NULL DEFAULT now(),
    enqueued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload     bytea       NOT NULL
) WITH (log_autovacuum_min_duration = 0);

CREATE INDEX jobs_ready_idx ON jobs (run_at, id) WHERE state = 'ready';
