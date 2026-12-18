# Architecture

## Design overview

A job queue that stores its jobs in PostgreSQL, written in Go. It has two interchangeable storage engines behind one `Store` interface (`internal/queue/queue.go`), so the same workers, tests and benchmark drive either one.

Delivery guarantee: **at-least-once**. A job can run more than once (for example if a worker dies mid-job). Handlers should be safe to repeat. What the queue guarantees is that a *stale* worker cannot record a result after its job was given to someone else (fencing, below).

## Features (all in both engines)

| Feature | How |
|---|---|
| Safe claiming | one job goes to one worker: `FOR UPDATE SKIP LOCKED` (row) or a unique claim record (log) |
| Lease + heartbeat | a claim lasts `Lease`; the worker extends it every `Lease/3` while the handler runs |
| Expired-lease recovery | maintenance puts abandoned jobs back (or dead-letters them if attempts are used up) |
| Retry with exponential backoff | `base * 2^(attempt-1)`, capped, with jitter (`backoff.go`) |
| Dead letters | `jq_dead` after `MaxAttempts` or a `queue.Permanent(err)` |
| Idempotency keys | `jq_idem`: same key, same job; keys expire after a TTL (24 h default) |
| Delayed jobs | `Delay` on enqueue |
| Transactional enqueue | `Enqueue(ctx, tx, ...)` accepts a `pgx.Tx`; rollback means the job never existed |
| Graceful shutdown | Ctrl+C stops claiming, running jobs may finish for `ShutdownGrace` |
| Failure handling | handler panic = failure; DB connection loss = reconnect, jobs recovered by lease expiry |

## Engine "row" (`row.go`)

One row per job in `jq_jobs`. Claim = `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1)`. Complete = `DELETE`. This is the conventional design.

MVCC implications: every claim UPDATE and every DELETE leaves a dead row version and dead index entries. PostgreSQL can only remove them once no open transaction could still need to see them. One long transaction with an old snapshot (a "horizon holder") stops cleanup, so the claim query's index scan has to step over a growing pile of dead entries at the front of the queue.

## Engine "log" (`log.go`, `logmaint.go`)

Append-oriented: nothing is updated or deleted in the hot path.

- `jq_log`: a job is one INSERT (immutable).
- `jq_claim`: a claim is an INSERT; its primary key (one row per log entry) is what makes "one winner" true.
- `jq_lease`: heartbeats INSERT new lease rows (never UPDATE).
- `jq_done`: the result is an INSERT; its primary key gives at most one result per job. This is also the **fence**: a stale worker's late result collides with the real one and is rejected.
- These four tables are range-partitioned by id. When every entry in a partition has a result and its id range is behind the safe bound, the whole partition is dropped. Retirement records a durable marker first so the next maintenance pass can finish an interrupted series of detach/drop statements. Concurrent detach can still wait on existing transactions.
- Each worker remembers a **hint** (an id below which it need not look). Late-committing low ids and abandoned claims are re-appended near the head by the maintenance **sweep** after `Grace` (10 s). The grace period alone is not a safe retirement watermark: an earlier id could still be uncommitted. Migration 004 assigns a top-level transaction ID before allocating a log id or signing a lease deadline. Maintenance reads the sequence and time, then inserts a tick with a new transaction ID. It advances its durable cursor only after that tick is behind the snapshot xmin (older write transactions have finished). The sweep can still move already-visible stragglers before that cursor advances.
- Lease recovery scans visible expired entries while retaining its earlier time cursor until the tick fence is safe. A renewal and a recovery of the same entry lock its existing claim row. Recovery rechecks the lease after acquiring that lock, so a previously selected candidate cannot be expired on the basis of a stale read. Timestamps assume a reasonably stable database clock. The claim and done uniqueness constraints still enforce at-least-once semantics; handlers must tolerate retries.
- Delayed jobs and retries wait in an ordinary table `jq_delayed` and are promoted by maintenance. This table does see deletes, but only for deferred jobs.

Trade-offs: more tables and moving parts; strict FIFO and priorities are weaker; a long-running job keeps its whole partition alive; a grace period for stragglers and potentially longer scans/retention while older writes remain open; maintenance has to run (the worker runs it, or run `RunMaintenance` elsewhere).

## Shared tables

`jq_uid_seq` (job identity), `jq_idem`, `jq_dead`, `jq_state` (small key/value for maintenance), `jq_schema_migrations`.

## Concurrency model (Go)

Each worker goroutine owns one database connection (a `pgx.Conn` is not safe for concurrent use). While a job runs, a second goroutine heartbeats on the *same* connection; the worker goroutine joins it before touching the connection again. Database calls made after Stop use a context that is not cancelled by Stop, so an in-flight job can still record its result.

## Measuring

Queue statements carry tag comments (`/* jq:claim */`, ...). The benchmark reads `pg_stat_statements` once a second and classifies normalized statement text, including on versions that strip comments. It attributes calls, `shared_blks_hit` and `shared_blks_read` per tag. Hits and reads are kept separate: a hit means the page was found in PostgreSQL's shared buffers, a read means it had to be fetched from the OS (which may itself be cached). Their sum is "page accesses", not disk reads.
