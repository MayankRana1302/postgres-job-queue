# Benchmark report

One row per run. Latencies in ms. `hits/claim` = shared-buffer hits per claim statement call (from pg_stat_statements). `late` = last third of the condition phase; `rec` = last third of the recovery phase. Runs marked INVALID failed a health check (see summary.json) and must not be used as evidence.

| run | engine | scenario | rate | workers | valid | base claim p99 | late claim p99 | x | rec claim p99 | base hits/claim | late hits/claim | x | base done/s | late done/s | base enq p99 | late enq p99 | late complete p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| log-baseline-20261216-151128 | log | baseline | 200 | 4 | yes | 2.54 | 2.70 | 1.1 | 2.84 | 21.5 | 22.0 | 1.0 | 200 | 200 | 1.95 | 1.99 | 1.83 |
| log-baseline-20261216-153250 | log | baseline | 200 | 4 | yes | 2.80 | 3.32 | 1.2 | 3.38 | 21.7 | 22.1 | 1.0 | 200 | 200 | 2.10 | 2.55 | 2.07 |
| log-idle-rc-20261216-151649 | log | idle-rc | 200 | 4 | yes | 2.87 | 3.05 | 1.1 | 3.02 | 21.8 | 22.1 | 1.0 | 200 | 200 | 2.05 | 3.00 | 1.84 |
| log-idle-rc-20261216-153811 | log | idle-rc | 200 | 4 | yes | 3.21 | 3.16 | 1.0 | 3.29 | 22.0 | 22.0 | 1.0 | 200 | 200 | 2.50 | 2.34 | 2.08 |
| log-snapshot-20261216-150608 | log | snapshot | 200 | 4 | yes | 3.26 | 3.22 | 1.0 | 3.19 | 22.0 | 22.0 | 1.0 | 200 | 200 | 2.50 | 2.48 | 2.18 |
| log-snapshot-20261216-154851 | log | snapshot | 200 | 4 | yes | 3.11 | 3.22 | 1.0 | 2.94 | 21.9 | 22.0 | 1.0 | 200 | 200 | 2.38 | 2.51 | 2.08 |
| row-baseline-20261216-152209 | row | baseline | 200 | 4 | yes | 1.74 | 1.62 | 0.9 | 2.01 | 62.6 | 7.5 | 0.1 | 200 | 200 | 1.43 | 1.68 | 1.05 |
| row-baseline-20261216-155412 | row | baseline | 200 | 4 | yes | 1.71 | 1.99 | 1.2 | 3.50 | 16.1 | 27.2 | 1.7 | 200 | 200 | 1.98 | 1.96 | 1.20 |
| row-idle-rc-20261216-152730 | row | idle-rc | 200 | 4 | yes | 1.88 | 2.25 | 1.2 | 1.64 | 53.8 | 26.3 | 0.5 | 200 | 200 | 1.65 | 1.93 | 1.64 |
| row-idle-rc-20261216-154331 | row | idle-rc | 200 | 4 | yes | 1.95 | 2.16 | 1.1 | 2.70 | 50.7 | 8.3 | 0.2 | 200 | 200 | 1.73 | 1.78 | 1.46 |
| row-snapshot-20261216-150048 | row | snapshot | 200 | 4 | yes | 2.67 | 20.02 | 7.5 | 3.66 | 91.9 | 29849.2 | 324.8 | 200 | 200 | 2.19 | 8.65 | 14.79 |
| row-snapshot-20261216-155932 | row | snapshot | 200 | 4 | yes | 2.36 | 21.30 | 9.0 | 3.04 | 5.9 | 13027.5 | 2208.8 | 200 | 200 | 2.66 | 8.48 | 22.64 |
