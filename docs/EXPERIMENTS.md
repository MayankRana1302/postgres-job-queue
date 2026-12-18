# Experiment method

## Question

Does a long-running transaction (an old snapshot) slow down a PostgreSQL job queue, and does a design that never updates or deletes rows in its hot path avoid that?

Rationale: PostgreSQL keeps old row versions until no open transaction could still see them. A queue that UPDATEs a row to claim it and DELETEs it to finish it creates dead versions all the time. If one transaction holds an old snapshot, cleanup (VACUUM) cannot remove anything newer than it, and the claim query's index scan has to step over a growing pile of dead entries.

## What runs

`bench run` starts, in one process:
- **producers**: open-loop at a fixed `-rate` jobs/s (intended arrival times are fixed; each producer enqueues synchronously, so a slow database can create backlog, late arrivals and, if sufficiently slow, a lower achieved arrival rate). Enqueue latency and scheduler delay (actual start minus intended start) are recorded per job.
- **workers**: the real `queue.Worker` (`-workers` goroutines, one connection each), with a handler that sleeps `-work` (default 0, i.e. it measures the queue itself). Claim, work and completion times are recorded by an observer.
- **holder** (condition phase only): `snapshot` = `BEGIN ISOLATION LEVEL REPEATABLE READ` plus one query, held open. `idle-rc` = an idle `READ COMMITTED` transaction after one trivial statement; this is the control, which should NOT hold anything back. `baseline` = no extra transaction at all.
- **sampler**: once a second reads `pg_stat_statements` and attributes each statement to a tag (claim, enqueue, complete, fail, heartbeat, maintain) in Go, from the statement's normalised text (`cmd/bench/classify.go`), not from SQL comments, because some PostgreSQL versions (19, on the Windows test machine) do not keep comments in `pg_stat_statements.query`. It records per tag (calls, `shared_blks_hit`, `shared_blks_read`, exec time), dead tuples and relation size, the age of the oldest xmin held by any backend, and machine CPU.
- **VACUUM**: at the start of recovery (2 s after the holder rolls back) `VACUUM (VERBOSE)` runs; its output is saved to `vacuum.txt`.

## Phases

warm-up (not analysed) -> baseline -> condition (holder open) -> recovery (holder released, VACUUM run). Profiles: `smoke` 3/6/12/8 s, `short` 20 s/60 s/180 s/60 s, `full` 3/5/15/5 min.

Measurement windows: `baseline` (whole phase), `condition_late` (last third of condition), `recovery_late` (last third of recovery).

## Run health checks (a run failing any is marked INVALID and not used as evidence)

- scheduler delay p99 < 20 ms (the load generator kept its schedule)
- achieved >= 99% of the target arrival rate
- no definite enqueue failures in the measured window
- no ambiguous enqueue outcomes across the whole run, and end-of-run counts reconcile (added after the historical Linux campaign)
- baseline machine CPU < 70% (CPU-bound runs measure the CPU, not the queue)
- the queue drained after the run (the database remaining count must be exactly zero; unknown counts fail)
- sampler queries complete without errors, manual vacuum succeeds if requested, and the run is not interrupted
- in holder scenarios the sampled condition window must contain the intended open transaction
- `pg_stat_statements` attribution found the enqueue, claim and complete statements (a run where it finds none would report all-zero buffer metrics)
- `snapshot`: the holder really held an xmin in >= 95% of samples; `idle-rc`: it held one in <= 5%

These thresholds are experimental validity criteria, not guarantees. Passing runs may still be affected by unmeasured confounders.

## What is stored per run (`results/<engine>-<scenario>-<timestamp>/`, never overwritten)

`config.json`, `environment.txt` (versions and PostgreSQL settings), `enqueue.csv`, `claims.csv`, `jobs.csv`, `samples.csv` (raw), `timeseries.csv` (per second), `summary.json`, `vacuum.txt`, `chart.svg`. `bench report` turns all `summary.json` files into `REPORT.md`, one row per run.

## Known confounders

- The benchmark, the producers, the workers and PostgreSQL share one machine (2 vCPU in the Linux campaign, 2 cores / 4 threads in the Windows diagnostics). CPU contention is measured (machine CPU %) but not eliminated.
- `pg_stat_statements` attributes page accesses to the statements that cause them; it does not capture time spent outside statements (network, Go code).
- Autovacuum is on with default settings. While a snapshot is held it cannot remove anything the snapshot may still need. Outside that, its timing makes the row engine's baseline numbers vary from run to run (see the spread across repeats).
- Absolute numbers depend on hardware, PostgreSQL version and settings. Only the within-run comparison (baseline vs condition vs recovery) and the engine comparison on the same machine are meaningful.
- `Grace` (10 s) is the age threshold for sweeping visible stragglers; it is not a guarantee of execution latency. The newer watermark fence prevents skipping open writes but can increase maintenance work and retention. The historical experiment did not benchmark that revision.

## Diagnostic: sampler overhead (`-sample-mode`)

In standard mode the sampler runs three queries every second (`pg_stat_statements`, relation sizes and dead tuples, horizon). To measure whether that monitoring contributes to scheduler delay, `bench run -sample-mode reduced-relations` runs the relation-size query only every 5th second and holds the last value in between. `standard` (the default) is unchanged. This is an experiment on monitoring cost, not an optimisation.

- Held values are marked: `samples.csv` has `rel_fresh` and `rel_age_s`, `timeseries.csv` has `rel_age_s` (0 = measured in that second, 1-4 = held, -1 = no sample or never measured). The chart identifies values held between measurements.
- Every individual sampler query duration is saved in `sampler_queries.csv`; `summary.json` (`sampler_query_timing`) and the run output give count, failures, p50, p95, p99 and max per query. Errors are included in the query CSV; a failed refresh invalidates the run even if the previous sample can be retained. `config.json` and `summary.json` record `sample_mode`; `REPORT.md` has `sample mode` and relation-query columns (older runs show `n/a (older run)`).
- Held dead-tuple and size values can be up to 4 s old; window summaries that read "the last sample" (`dead_tuples_end`, `relations_size_mb_end`) inherit that.
- Do not conclude anything from one standard run and one reduced run. Alternate the two modes with everything else identical (same engine, scenario, rate, workers, profile, machine state), several repeats each, and compare scheduler delay p99, enqueue p99, the relation query's p99/max, and CPU across the repeats. Runs that fail a health check stay INVALID in both modes.

## Shutdown and enqueue accounting

- At the end of the run the schedule stops (no new arrivals). An enqueue already in flight is **not** cancelled with it; it may run for up to `-enqueue-grace` (default 10 s, recorded in `config.json`) and is then cancelled. Before the deadline behaviour is unchanged.
- Every attempt gets an `outcome` in `enqueue.csv`: `ok`, `failed` (the server returned an error: definitely not enqueued), or `ambiguous_cancelled` / `ambiguous_timeout` / `ambiguous_connection` (the client cannot know whether the commit happened). The actual error text is in `error`. `producer` and `intended_us` (the scheduled start, run-relative) are appended after the original four columns.
- `summary.json` → `enqueue_accounting` reconciles client tallies (including worker-observed successful completions) with the database remaining and dead-letter counts: `finished + remaining + dead - confirmed` must be between 0 and the number of ambiguous enqueues; that difference is reported as `ambiguous_committed`. `left_in_queue_at_end` comes from the database; -1 means the final count could not be read, not negative actual work. This is INVALID.
- Two new health checks: no ambiguous outcomes, and reconciliation. A run with any ambiguous enqueue is INVALID, and so is one that does not reconcile. `no enqueue failures` now counts definite failures only; ambiguous ones are counted separately (`enqueue_ambiguous`) and still reduce the achieved arrival rate.

## Revision tracking

New runs record `benchmark_revision` in configuration and summary, and the report distinguishes historical runs from revision `004-log-visibility-lease-fence`. Keep new and historical measurements separate: the newer transaction-ID fences change log maintenance and add small amounts of work in enqueue/lease statements. Historical runs passed their original checks, not necessarily the updated checks. No new performance comparison has been measured for migration 004.
