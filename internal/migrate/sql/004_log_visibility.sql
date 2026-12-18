-- A tick is a fence only after all older write transactions have finished.
-- Discard old time-only ticks and rescan retained entries during the upgrade.
TRUNCATE jq_tick;
ALTER TABLE jq_tick ADD COLUMN xid_cutoff xid8 NOT NULL;
UPDATE jq_state SET val = 0 WHERE name = 'sweep_from';
UPDATE jq_state SET ts = 'epoch' WHERE name = 'recover_ts';
INSERT INTO jq_state (name, val) VALUES ('retire_partition', -1);

-- Assign the top-level transaction ID BEFORE allocating a log id or calculating
-- a lease deadline. Maintenance can then fence both values with a later xid.
CREATE FUNCTION jq_next_log_id() RETURNS bigint
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_current_xact_id();
    RETURN nextval('jq_log_seq');
END;
$$;

CREATE FUNCTION jq_lease_deadline(lease_seconds double precision) RETURNS timestamptz
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_current_xact_id();
    RETURN clock_timestamp() + make_interval(secs => lease_seconds);
END;
$$;
