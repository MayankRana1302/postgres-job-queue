#!/usr/bin/env bash
# Linux campaign (requires GNU shuf): runs every engine x scenario once per round, in a
# random order each round, so slow drift in the machine is not blamed on one
# engine. Usage: scripts/campaign.sh [rounds] [profile: smoke|short|full] [rate] [workers]
set -euo pipefail
ROUNDS=${1:-1}; PROFILE=${2:-short}; RATE=${3:-200}; WORKERS=${4:-4}
case "$PROFILE" in
  smoke) P="-warmup 3s -baseline 6s -condition 12s -recovery 8s" ;;
  short) P="-warmup 20s -baseline 60s -condition 180s -recovery 60s" ;;
  full)  P="-warmup 3m -baseline 5m -condition 15m -recovery 5m" ;;
  *) echo "profile must be smoke, short or full"; exit 2 ;;
esac
BENCH=${BENCH:-./bench}
if [ ! -x "$BENCH" ]; then
  go build -o bench ./cmd/bench
  BENCH=./bench
fi
for r in $(seq 1 "$ROUNDS"); do
  for combo in $(printf '%s\n' row:baseline row:snapshot row:idle-rc log:baseline log:snapshot log:idle-rc | shuf); do
    e=${combo%%:*}; s=${combo##*:}
    echo "=== round $r: $e / $s ($(date +%T))"
    "$BENCH" run -engine "$e" -scenario "$s" -rate "$RATE" -workers "$WORKERS" $P -out "${OUT:-results}" || { echo "run execution failed: $e $s (earlier run folders retained)" >&2; exit 1; }
  done
done
"$BENCH" report -dir "${OUT:-results}"
