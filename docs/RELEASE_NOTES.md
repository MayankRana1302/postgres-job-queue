# Release notes and validation record — 18 December 2026

## Scope

The current implementation includes shutdown accounting, statement attribution independent of SQL comments, and configurable relation sampling. The accounting change addresses a benchmark shutdown defect, not Windows disk stalls. No benchmark threshold has been relaxed.

Development, documentation and some verification were AI-assisted. The historical Linux experiments and accounting regression were executed in an AI-assisted Linux test environment; the Windows functional verification and diagnostics were run locally. This record distinguishes those environments and reported results; it does not imply independent re-execution of every test.

## Evidence retained

* The included Linux campaign was run on PostgreSQL 16.15, Go 1.24.7, 2 vCPU/7 GB, 200 offered jobs/s, 4 workers, and a 180-second condition. All 12 recorded runs passed their original health checks. These precede the newest health checks; they are evidence for the historical implementation at that load, not a retest of this revision.
* In the two row/snapshot runs, claim p99 was 20.02 and 21.30 ms late in the condition, compared with 2.67 and 2.36 ms before it. The log/snapshot runs measured 3.22 ms in both late-condition windows, with about 22 shared-buffer hits per claim call versus 13,027–29,849 for the row engine. These are shared-buffer page accesses, not disk reads. Both designs sustained the offered load; maximum throughput was not established.
* On Windows 10, PostgreSQL 19 and Go 1.27.5, the full verification suite passed locally on the sampler-mode build (both engines). The partition rotation case applies only to the log engine. This is independent of passing performance health checks.
* The latest accounting revision has reported passing Linux/PostgreSQL 16 tests, vet, Windows-target vet, conformance and clean-extraction validation. A 250 ms injected commit delay reproduced the premature cancellation symptom; the grace-period and reconciliation regression tests passed. The exact negative remaining-job count did not reproduce in that Linux experiment, but is covered by a unit test. The latest revision has not yet been verified on Windows. This documentation pass checked source and archive integrity without independently recompiling or rerunning the tests.

## Windows diagnosis (not performance evidence)

The Windows runs use a different PostgreSQL version, OS and machine (i5-7200U, 2 cores/4 logical processors, 16 GB RAM). The 10 ms timer probe returned p99 1.31 ms. Both producers often became late after long enqueue calls, rather than starting late from idle. This supports an enqueue-path stall, not simply a timer-resolution issue.

At 200 jobs/s, the six 90-second log/baseline sampler A/B runs had the following results. One valid run is not enough to establish a causal mode comparison.

| Mode | Scheduler delay p99 (ms) | Relation query count | Relation max (ms) | Valid |
|---|---:|---:|---:|---|
| standard | 98.94 | 89 | 155.96 | no |
| reduced-relations | 424.57 | 18 | 132.37 | no |
| standard | 3.71 | 89 | 378.25 | yes |
| reduced-relations | 5101.76 | 18 | 410.60 | no |
| standard | 1141.17 | 89 | 188.76 | no |
| reduced-relations | 193.52 | 18 | 272.34 | no |

Source: `sampler-ab-results.zip` (local diagnostic archive, not included). Reducing the heavy query from 89 to 18 calls did not consistently remove stalls. The wait-event capture (`jq-wait-events.txt` and `wait-diagnosis-results.zip`) strengthens the hypothesis of WAL write contention: producer stalls overlapped WAL-related waits in the sampled data. It does not establish why WAL writes stalled or prove defective storage. Diagnostic data is kept separate from the valid Linux campaign.

The Windows `pg_test_fsync` trial measured average single-8 KiB sync-write times of 86 µs for `open_datasync`, 5,870 µs for `fsync`, and 5,980 µs for `fdatasync`. The subsequent `wal_sync_method=fsync` benchmark was INVALID (86% of target arrivals, scheduler p99 14,295.13 ms). These trials are diagnostics, not a general comparison of sync methods. The original `open_datasync` method was restored and the setting was verified. Do not disable `fsync` or `synchronous_commit` as a workaround.

## Accounting correction

At the end of the schedule, new intended arrivals cease and in-flight enqueues get a configurable grace period (default 10 s). The harness records client-confirmed success, definite failure, or ambiguous outcome. At drain it compares worker-observed completions and database ready/delayed/running/dead counts with confirmed/ambiguous enqueues; an ambiguous or unreconciled run is INVALID. An unknown final count is not a successful reconciliation. This is benchmark accounting, not a change to the queue's at-least-once semantics.

## Release boundary

The experiment covers the given load and environments; Windows performance reproducibility and the final Windows accounting regression remain unverified. Additional platforms, higher loads, real handlers and full-duration stress tests are outside the measured scope. Historical `config.json` and `summary.json` export paths are redacted because they identify a temporary execution directory; all measurement values, health checks, software versions, dates, time series and charts are preserved.


## Visibility and validation hardening (migration 004)

The release adds transaction-ID fences for the log sweep and lease-recovery cursors, a persistent marker for interrupted partition retirement, and regression tests for each. The final source review also identified a renewal/expiry race. Renewals and recovery now take the same claim-row lock, and recovery rechecks for an unexpired lease after acquiring it. A database regression test models a renewal committed after an expiry candidate was selected. Benchmark validity now requires an actual holder transaction, successful sampler queries and requested vacuum, a non-interrupted run, and zero remaining jobs. The report records the benchmark revision and scripts propagate failed native commands.

Dependency checksums are included from the upstream pgx v5.7.2 dependency record and the matching pgx version from River v0.19.0. The GitHub Actions workflow resolves dependencies, vets, checks Windows compilation and runs the PostgreSQL 16-backed tests and low-load benchmark output smoke checks on both engines. Those smoke checks do not override the benchmark validity rules or compare performance. The earlier packaging pass was a static source and archive review: Go, PostgreSQL and PowerShell execution were unavailable in that environment. Historical benchmark data is unchanged and does not measure revision 004. Stop all older processes before upgrading; back up any real jobs.

## Final Linux verification and GitHub packaging (18 December 2026)

A separate Claude Linux/PostgreSQL 16 sandbox review of the 383,248-byte archive (SHA-256 `ef06f758368da5eb961a2c891f52758df5556b349bb576d88813a5ab2187e9eb`) reported passing `go vet`, Windows-target vet, `go test -p 1 ./...` and `jq verify -engine both -yes`. This includes the migration 004 revision. The report was supplied in chat; raw command logs were not supplied. The reviewer could not confirm `go mod tidy` or `go mod verify` offline and did not perform a line-by-line review of the new internal code.

The follow-up package changes only formatting in two benchmark Go files, the documentation and the MIT license. Go tooling is unavailable in the packaging environment, so formatting corrections were applied manually, with the Go source checked for whitespace-only changes. The formatter itself, full GitHub Actions job (including dependency resolution and smoke runs), and the Windows runtime verification of migration 004 have not been executed here. No new performance results are claimed.
