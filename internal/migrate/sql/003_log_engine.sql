-- Engine "log": append-oriented. Rows in these tables are inserted and never
-- updated or deleted. Space is reclaimed by dropping whole partitions.
-- The partitions themselves are created by queue maintenance (jq_log_p0, ...).

CREATE SEQUENCE jq_log_seq;

-- One entry per attempt of a job. A retry is a NEW entry with a higher attempt.
CREATE TABLE jq_log (
    id           bigint      NOT NULL,
    job_uid      bigint      NOT NULL,
    kind         text        NOT NULL,
    payload      bytea       NOT NULL,
    attempt      int         NOT NULL,   -- attempts already made
    max_attempts int         NOT NULL,
    enqueued_at  timestamptz NOT NULL,
    run_at       timestamptz NOT NULL,   -- when it became due
    appended_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (id)
) PARTITION BY RANGE (id);

-- At most one claim per log entry: the primary key is what makes claiming safe.
CREATE TABLE jq_claim (
    log_id     bigint      NOT NULL,
    worker     text        NOT NULL,
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (log_id)
) PARTITION BY RANGE (log_id);

-- Lease rows: the claim writes one, every heartbeat writes another.
CREATE TABLE jq_lease (
    log_id      bigint      NOT NULL,
    lease_until timestamptz NOT NULL
) PARTITION BY RANGE (log_id);
CREATE INDEX jq_lease_log_idx ON jq_lease (log_id);
CREATE INDEX jq_lease_until_idx ON jq_lease (lease_until);

-- At most one result per log entry. Whoever inserts it first owns the outcome,
-- which is how a stale worker is stopped from finishing a job that was recovered.
CREATE TABLE jq_done (
    log_id bigint      NOT NULL,
    outcome text       NOT NULL CHECK (outcome IN ('ok', 'failed', 'expired', 'moved')),
    at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    error  text,
    PRIMARY KEY (log_id)
) PARTITION BY RANGE (log_id);

-- Jobs that are not due yet (delayed enqueue, retry backoff). Ordinary table
-- with deletes: only deferred jobs use it, never the immediate path.
CREATE TABLE jq_delayed (
    job_uid      bigint      PRIMARY KEY,
    kind         text        NOT NULL,
    payload      bytea       NOT NULL,
    attempt      int         NOT NULL,
    max_attempts int         NOT NULL,
    enqueued_at  timestamptz NOT NULL,
    run_at       timestamptz NOT NULL
);
CREATE INDEX jq_delayed_run_idx ON jq_delayed (run_at);

-- Sequence position recorded about once a second. Used to know which ids are
-- old enough that no enqueue transaction can still be about to commit them.
CREATE TABLE jq_tick (
    at      timestamptz PRIMARY KEY,
    seq_val bigint      NOT NULL
);
