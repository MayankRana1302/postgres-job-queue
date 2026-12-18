# Scheduler delay diagnosis

The benchmark records intended and actual enqueue start times. A failed scheduler-delay check means that the workload did not follow its intended arrival schedule; it does not, by itself, identify a faulty generator.

## How the metric is calculated

| Component | Implementation |
|---|---|
| Producer connection | `cmd/bench/main.go`: `produce` |
| Per-producer arrival schedule and enqueue timing | `cmd/bench/accounting.go`: `runProducer` |
| Wait until intended start | `cmd/bench/main.go`: `sleepUntil` |
| Monotonic timestamps | `internal/clock/` |
| Percentile and health check | `cmd/bench/summary.go` |

For each producer the schedule advances by `interval = producers / rate` seconds. It is not shifted to accommodate slow database operations. Scheduler delay is the actual start minus the intended start; enqueue latency is the time spent in the call. The scheduler-delay p99 limit is 20 ms over the measured window.

With 2 producers and an offered rate of 200 jobs/s, each producer has a 10 ms interval. Since each producer enqueues synchronously on one connection, a long enqueue can delay many following events even if the OS timer is working normally. Conversely, a late wake from idle can cause scheduler delay without an unusually slow preceding enqueue.

## Diagnostic tools

On Windows, `scripts/diagnose.ps1` builds `schedcheck` and `timerprobe` and analyses all run folders under `results/`. It writes a fresh report under `diagnosis/` without modifying any benchmark output.

```powershell
.\scripts\diagnose.ps1
.\bin\timerprobe.exe -interval 10ms -duration 60s
.\bin\schedcheck.exe <run-folder>
```

The episode reports distinguish backlog (the previous enqueue just finished) from wake lag (the producer was idle and started late). These classifications are diagnostic hints, not proof that a specific component caused the stall. Compare episodes across producers and correlate timestamps with server-side wait events.

## Investigation method

1. Capture machine details, power state, PostgreSQL settings and `pg_test_fsync` results on the same storage volume. Keep durability enabled.
2. Measure timer lateness without database activity. An acceptable idle result does not rule out scheduler contention under load.
3. Correlate benchmark episodes with PostgreSQL wait events, slow statements and checkpoints. Avoid permanent global logging changes for a diagnostic run.
4. If further calibration is needed, vary only the offered rate, with engine, worker count, scenario, profile and machine state held constant. Record each rate separately.
5. Consider sampler cost separately. The `-sample-mode reduced-relations` flag runs the relation-size query every fifth sample while retaining the other query cadences. Compare repeated runs; no health threshold changes.

## Findings and limitations

The Windows PostgreSQL 19 diagnostics showed that both engines could sustain the average target arrival rate despite substantial burst delays. The idle timer probe returned p99 1.31 ms, and the dominant late-event category was producer backlog. Concurrent WAL-related waits and long enqueue calls support WAL-write contention as a likely contributor; they do not establish the underlying storage or OS cause.

Reducing relation sampling did not consistently remove stalls. Switching from `open_datasync` to `fsync` produced a substantially worse benchmark run on the tested machine; the original method was restored. See the [validation record](RELEASE_NOTES.md) for the observed values. Invalid runs remain excluded from the engine performance comparison.

The later accounting fix allows in-flight enqueues a bounded grace period after schedule cancellation and reconciles confirmed and ambiguous outcomes at drain. It does not remove the original scheduler-delay health check or fix storage latency. A decoupled arrival scheduler with bounded dispatch queues is a possible future benchmark design, but is not implemented here.
