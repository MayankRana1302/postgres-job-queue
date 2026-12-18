# PostgreSQL Job Queue

A durable job queue in Go with two interchangeable PostgreSQL storage engines. The project compares how a conventional row-based queue and an append-oriented, partitioned queue behave when a long-running transaction holds an old MVCC snapshot.

## Overview

| Engine | Claim | Completion | Storage |
|---|---|---|---|
| `row` | `UPDATE` with `FOR UPDATE SKIP LOCKED` | `DELETE` | One mutable row per job |
| `log` | Insert a unique claim | Append a result | Range-partitioned log; completed partitions retired |

Both engines share the same worker, queue interface, conformance suite and benchmark harness.

- Concurrent job claiming, at-least-once execution, leases, heartbeats and stale-worker fencing.
- Exponential-backoff retries with jitter, dead letters, delayed jobs and idempotency keys.
- Transactional enqueue, graceful shutdown, panic handling and recovery after connection loss.
- CLI, embedded SQL migrations, database-backed conformance tests and a benchmark with per-run health checks.

In the historical experiment at 200 jobs/s on PostgreSQL 16.15, a held snapshot raised row-engine claim p99 by **7.5–9.0×** in two valid runs. The log engine stayed near **3.2 ms** in the same condition. It has a higher healthy-case cost and weaker ordering guarantees; these results are not a claim of maximum throughput.

[Architecture](docs/ARCHITECTURE.md) · [Experiment method](docs/EXPERIMENTS.md) · [Benchmark report](results-cloud-pg16/REPORT.md) · [Validation record](docs/RELEASE_NOTES.md)

## Validation status

| Environment / test | Result |
|---|---|
| Linux / PostgreSQL 16.15 | Conformance passed for both engines in the reported verification |
| Windows 10 / PostgreSQL 19 | All applicable conformance checks passed on the sampler-mode revision |
| Linux benchmark campaign | 12 of 12 runs passed the original health checks |
| Windows benchmark campaign | Inconsistent scheduler delay; diagnostic only, not used for the engine comparison |
| Accounting revision | Linux verification reported passing; Windows verification not repeated |
| Visibility and validation hardening (migration 004) | Linux / PostgreSQL 16: all tests passed. GitHub Actions CI passed, including Windows cross-compilation. Windows runtime verification pending. |

Development and verification provenance, including limitations, are documented in [release notes](docs/RELEASE_NOTES.md). The migration 004 test results were reported by a separate sandbox review on 18 December 2026; the latest packaging pass did not rerun them. Delivery is at-least-once, not exactly-once; handlers must tolerate repeated execution. This is an experimental implementation, not a production certification.

## Upgrading an existing database

Stop all producers, workers and maintenance processes before applying migration 004, then rebuild them from the same revision. Back up existing data first. The migration resets maintenance watermarks and removes old advisory tick records; it does not delete queued jobs. It cannot restore jobs already lost or repair partitions partially detached by an older revision. Use a fresh scratch database for experiments.

## Getting started

### Windows (PowerShell)

Requirements: Go 1.24 or newer, PostgreSQL 14 or newer (16 used by CI), and `psql` on PATH. Enable `pg_stat_statements` in `shared_preload_libraries` for benchmark runs.

1. Clone or extract the repository into a new directory.
2. Open PowerShell in that folder:
   ```powershell
   Set-ExecutionPolicy -Scope Process Bypass
   .\scripts\setup.ps1
   ```
   `setup.ps1` creates two databases (`jobqueue_bench`, `jobqueue_test`) if missing, enables `pg_stat_statements` in them, runs `go mod tidy` (needs internet once, to fetch pgx), and builds `bin\jq.exe`, `bin\bench.exe`, `bin\dbcheck.exe`. It warns if `pg_stat_statements` is not in `shared_preload_libraries`.
3. For manual CLI commands with a different host, port, user or database, set `$env:DATABASE_URL` (default: `host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench`; password from `PGPASSWORD`).

### Verify (dedicated test database)

```powershell
.\scripts\verify.ps1
```
The setup script prompts for the database password if `PGPASSWORD` is unset. Verification runs `go vet`, unit tests and conformance against the scratch database `jobqueue_test` (its `jq_*` tables are emptied). Check the command output for failures. The log-specific visibility and partition checks are not applicable to the row engine. Automatic verification also runs in GitHub Actions on pushes and pull requests (PostgreSQL 16, Linux plus Windows-target compilation and low-load benchmark output checks for both engines). CI smoke results are not performance evidence.

### Demo and CLI

Use a scratch database for the following examples.

```powershell
$env:DATABASE_URL = "host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench"
.\bin\jq.exe migrate
.\bin\jq.exe enqueue -engine log -kind echo -payload hello -n 3
.\bin\jq.exe enqueue -engine log -kind echo -key order-42        # same key twice = one job
.\bin\jq.exe enqueue -engine log -kind flaky -delay 5s            # delayed job
.\bin\jq.exe work -engine log -concurrency 4                      # Ctrl+C = graceful stop
.\bin\jq.exe status -engine log
.\bin\jq.exe dead list -engine log ; .\bin\jq.exe dead retry -engine log
```
`.\scripts\demo.ps1` runs a short version of this. Demo job kinds: `echo`, `sleep` (payload like `5s`), `flaky` (fails twice), `boom` (always fails), `panic`. For the Go interfaces, see `internal/queue` (`Store`, `Worker`, `WorkerConfig`).

### Linux (existing PostgreSQL instance)

The CLI and benchmark can also be built directly on Linux. With `go`, `psql`, and dedicated databases `jobqueue_bench` and `jobqueue_test` available:

```bash
go mod tidy
mkdir -p bin
go build -o bin/jq ./cmd/jq
go build -o bin/bench ./cmd/bench
```

Set `DATABASE_URL` and supply credentials via the PostgreSQL client environment. Enable `pg_stat_statements` in the benchmark database before running the benchmark. For a Linux campaign with GNU `shuf` installed, use `BENCH=./bin/bench bash scripts/campaign.sh 2 short 200 4`. The campaign must use the benchmark database, not the verification database.

## Benchmark commands

**Warning:** benchmark setup resets queue tables and statistics. Run it only against a dedicated benchmark database. Keep the environment and workload consistent across runs.

```powershell
.\scripts\campaign.ps1 -Profile smoke                  # ~35 s per run; checks the pipeline only
.\scripts\campaign.ps1 -Profile short -Rounds 2        # ~5 min per run, 6 runs per round (about 1 h for 2 rounds)
.\scripts\campaign.ps1 -Profile full  -Rounds 3        # design profile, 28 min per run (about 8.5 h for 3 rounds)
```
Single run, everything configurable:
```powershell
$env:DATABASE_URL = "host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench"
.\bin\bench.exe run -engine row -scenario snapshot -rate 200 -workers 4 -producers 2 `
   -warmup 3m -baseline 5m -condition 15m -recovery 5m -label "local run"
.\bin\bench.exe report -dir results
```
Each run gets its own folder under `results\` (never overwritten) with `summary.json`, `chart.svg` (open in a browser), `timeseries.csv`, raw CSVs and `vacuum.txt`. `REPORT.md` has one row per run; any run marked INVALID failed a health check and must not be used. Method and confounders: `docs/EXPERIMENTS.md`. If baseline CPU exceeds 70%, the run is marked invalid. Lower-rate trials must be recorded separately; never combine them with the 200 jobs/s results.

## Benchmark results

Environment: PostgreSQL 16.15, Go 1.24.7, Linux, 2 vCPU, 7 GB RAM. Offered load: 200 jobs/s, 4 workers (1 connection each), jobs do no work (this measures the queue itself), 100-byte payloads, `short` profile: 20 s warm-up, 60 s baseline, 180 s condition, 60 s recovery. Two repeats of each of 6 combinations (random order), 12 runs, all passed the original health checks. These are historical results from 16 December 2026, before the sampler-mode, enqueue-accounting and log-visibility changes (see [methodology](docs/EXPERIMENTS.md)). "Late" = last third of the condition phase; "recovery" = last third of the recovery phase. A snapshot = `REPEATABLE READ` transaction held open for the condition phase; VACUUM was run 2 s after it was released. Each cell shows the two repeats.

| engine / condition | claim p99, ms: baseline -> late -> recovery | buffer hits per claim call, late | buffer hits per finished job, baseline -> late |
|---|---|---|---|
| row / no extra transaction | 1.74 -> 1.62 -> 2.01 ; 1.71 -> 1.99 -> 3.50 | 7.5 ; 27.2 | 184 -> 32 ; 60 -> 97 |
| row / idle READ COMMITTED (control) | 1.88 -> 2.25 -> 1.64 ; 1.95 -> 2.16 -> 2.70 | 26.3 ; 8.3 | 184 -> 92 ; 174 -> 65 |
| **row / REPEATABLE READ snapshot held** | **2.67 -> 20.02 -> 3.66 ; 2.36 -> 21.30 -> 3.04** | **29,849 ; 13,028** | **268 -> 48,146 ; 26 -> 42,060** |
| log / no extra transaction | 2.54 -> 2.70 -> 2.84 ; 2.80 -> 3.32 -> 3.38 | 22.0 ; 22.1 | 83 -> 89 ; 87 -> 87 |
| log / idle READ COMMITTED (control) | 2.87 -> 3.05 -> 3.02 ; 3.21 -> 3.16 -> 3.29 | 22.1 ; 22.0 | 86 -> 88 ; 88 -> 88 |
| log / REPEATABLE READ snapshot held | 3.26 -> 3.22 -> 3.19 ; 3.11 -> 3.22 -> 2.94 | 22.0 ; 22.0 | 88 -> 88 ; 87 -> 88 |

### Observations and constraints

1. **The row engine degrades under a held snapshot.** Claim p99 rose about 7.5x and 9x (2.7 -> 20.0 ms and 2.4 -> 21.3 ms); the claim statement went from about 6-92 buffer hits per call (baseline) to 13,000-30,000; dead tuples reached about 72,000 by the end of the condition phase; whole-machine CPU went from about 16-21% to 91-93%; enqueue p99 rose from about 2.2-2.7 ms to about 8.5 ms and completion p99 to 15-23 ms. In one of the two runs jobs waited a p99 of 2.4 s between becoming due and being claimed. After the snapshot was released and VACUUM ran, claim p99 returned to 3.0-3.7 ms (baseline 2.4-2.7 ms).
2. **The controls did not degrade**, supporting the held snapshot as the mechanism rather than the presence of a second connection or an idle transaction alone.
3. **The log engine was flat** under the same snapshot (p99 about 3.2 ms and 22 buffer hits per claim throughout).
4. **The log engine has a higher healthy-case cost.** In the healthy case it was slower per claim than the row engine here: claim p99 about 2.5-3.3 ms vs 1.7-2.7 ms, and machine CPU about 22-30% vs 16-22%. It also has the design costs listed in `docs/ARCHITECTURE.md` (weaker FIFO/priorities, a `Grace` window and transaction-visibility fences for late-committing enqueues, partition retention, more moving parts).
5. **The row engine's baseline varies a lot** from run to run (hits per job 26-268) consistent with autovacuum timing changing the number of dead entries. The ratios above therefore depend on which baseline you pick; the absolute late-phase values are the more reliable comparison.
6. **Throughput was not the variable.** All 12 runs sustained 200 jobs/s (the offered load), so this campaign shows latency, CPU and buffer cost at that load, not a maximum throughput. One row/snapshot run showed a stretch in the middle of the condition phase where claim cost dropped back to near zero and then climbed again; the reason for that transient change was not established.
7. **Limits:** 3-minute condition phase (design profile is 15 minutes), one rate, one worker count, 2 repeats, PostgreSQL 16 not 19, Linux not Windows, benchmark and database on the same 2 vCPUs. The comparison uses a conventional row engine, not an exhaustively tuned implementation (for example it was not tuned with aggressive per-table autovacuum settings), so the comparison is between these two implementations at default settings.

The included [report](results-cloud-pg16/REPORT.md), per-run summary JSON, environment/configuration, time series, VACUUM logs and charts are in `results-cloud-pg16/`. The full original raw measurements were distributed separately as `results-cloud-pg16.zip` and are not included in this release archive. Example charts: [row snapshot](results-cloud-pg16/row-snapshot-20261216-150048/chart.svg) and [log snapshot](results-cloud-pg16/log-snapshot-20261216-150608/chart.svg).

### Statement attribution

`pg_stat_statements` on PostgreSQL 19 (observed during Windows diagnostics) does not keep the `/* jq:claim */` comments, so the benchmark reported 0 buffer hits per claim. `cmd/bench` now classifies statements from their normalised text (`classify.go`) and a run is marked INVALID if enqueue, claim or complete cannot be attributed. Covered by classifier tests captured on PostgreSQL 16 (see `cmd/bench/classify_test.go`), and the attribution health check passed in the subsequent Windows/PostgreSQL 19 runs. The 12 cloud runs above used the comment-based collector on PostgreSQL 16, which keeps comments; on that data both collectors give identical totals.

### Claim planning under backlog

A regression test that queues 20,000 jobs before any worker starts showed that, with fresh planner statistics, PostgreSQL planned the claim as "find all unclaimed entries, sort, take the first", so claim cost grew with backlog (a 20,000-job drain took about 47 s; with the fix about 12 s; in an isolated query 10,142 -> 36 buffer hits). The log engine now sets `enable_sort`, `enable_hashjoin` and `enable_mergejoin` off on its own claim connection only. The `large backlog drains without slowing down` check fails without that and passes with it. The benchmark campaign was rerun on the fixed code (an earlier round on the unfixed code is not used).

## Repository layout

```text
cmd/
  jq/                  Queue CLI
  bench/               Load generator, metrics and reports
  dbcheck/             Legacy database connectivity/schema probe
  producer/            Legacy enqueue workload probe
  schedcheck/          Producer stall analysis
  timerprobe/          Timer-lateness probe
internal/
  queue/               Storage engines, worker and maintenance
  migrate/             Embedded SQL migrations
  conformance/         Behaviour and recovery checks
  db/                  Connection configuration
  stats/               Latency percentiles
  clock/               Monotonic clock
scripts/               Setup, demo, verification and campaigns
docs/                  Architecture, experiment method and validation
results-cloud-pg16/    Historical benchmark summaries and charts
db/schema.sql          Legacy probe schema (not used by jq migrations)
```

The queue CLI uses `internal/migrate/sql/`; the standalone `jobs` table in `db/schema.sql` is only for the earlier producer/connectivity probes.

For diagnostic tooling and known Windows timing behaviour, see [scheduler delay diagnosis](docs/SCHED_DELAY_DIAGNOSIS.md).

## License

This project is released under the [MIT License](LICENSE). Third-party dependencies remain subject to their respective licenses.
