-- Objects shared by both engines.

CREATE SEQUENCE jq_uid_seq;

-- Idempotency keys: one row per key. Old rows are deleted by maintenance.
CREATE TABLE jq_idem (
    key        text        PRIMARY KEY,
    job_uid    bigint      NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX jq_idem_created_idx ON jq_idem (created_at);

-- Dead-letter table: jobs that used all their attempts (or failed permanently).
CREATE TABLE jq_dead (
    job_uid     bigint      NOT NULL,
    engine      text        NOT NULL,
    kind        text        NOT NULL,
    payload     bytea       NOT NULL,
    attempts    int         NOT NULL,
    last_error  text,
    enqueued_at timestamptz NOT NULL,
    died_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (engine, job_uid)
);

-- Small key/value state used by the log engine's maintenance.
CREATE TABLE jq_state (
    name text PRIMARY KEY,
    val  bigint,
    ts   timestamptz
);
INSERT INTO jq_state (name, val, ts) VALUES
    ('sweep_from', 0, NULL),
    ('recover_ts', NULL, 'epoch');
