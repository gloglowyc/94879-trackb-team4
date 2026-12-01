#!/usr/bin/env bash
# B1: one reproducible run of the extended workload from a clean Kafka state.
# Usage: bash scripts/b1_run.sh <label> <parquet_mode> [rate] [history_rows]
#   e.g. bash scripts/b1_run.sh before rewrite 500
#        bash scripts/b1_run.sh after  parts   500
#        bash scripts/b1_run.sh diag_off off   500   (diagnostic: persistence disabled)
#   history_rows (default 0): pre-existing feature history in features.parquet at start,
#   created by scripts/b1_seed_history.py (same starting state for every compared run).
set -euo pipefail
LABEL=${1:?label, e.g. before}
MODE=${2:?parquet_mode: rewrite | parts | off}
RATE=${3:-500}
HIST=${4:-0}
WORKLOAD=data/challenges/b1_long_ticks.jsonl
OUT=evidence/b1/$LABEL
COMPOSE="docker compose -f docker/compose.yaml"
now() { python -c 'import time; print(f"{time.time():.3f}")'; }

mkdir -p "$OUT"
echo "[b1] 1/5 clean start: recreate broker (empties topics + consumer-group offsets)"
$COMPOSE up -d --force-recreate broker >/dev/null
until [ "$(docker inspect -f '{{.State.Health.Status}}' broker)" = "healthy" ]; do sleep 2; done
rm -f data/processed/features.parquet
rm -rf data/processed/features_parts
if [ "$HIST" -gt 0 ]; then
  echo "[b1]     seeding $HIST rows of earlier feature history"
  python scripts/b1_seed_history.py --rows "$HIST" | tee "$OUT/seed.log"
fi

EXPECTED=$(grep -c . "$WORKLOAD")
{
  echo "label=$LABEL"; echo "parquet_mode=$MODE"; echo "rate=$RATE"; echo "history_rows=$HIST"; echo "workload=$WORKLOAD ($EXPECTED raw messages)"
  echo "date=$(date)"; echo "git=$(git rev-parse --short HEAD 2>/dev/null || echo n/a)"
  echo "python=$(python --version 2>&1)"; echo "machine=$(uname -m) $(sysctl -n machdep.cpu.brand_string 2>/dev/null || true)"
} > "$OUT/run_info.txt"

echo "[b1] 2/5 start featurizer (parquet_mode=$MODE)"
python features/featurizer.py --parquet_mode "$MODE" --metrics_csv "$OUT/featurizer_metrics.csv" > "$OUT/featurizer.log" 2>&1 &
FPID=$!
trap 'kill -TERM $FPID 2>/dev/null || true' EXIT
sleep 5

echo "[b1] 3/5 start lag sampler"
python scripts/b1_lag_sampler.py --out "$OUT/lag.csv" --raw "$OUT/lag_raw.txt" \
  --expected_end "$EXPECTED" --interval 2 --max_seconds 1500 --pid "$FPID" | tee "$OUT/sampler.log" &
SPID=$!

echo "[b1] 4/5 replay $WORKLOAD at --rate $RATE"
echo "replay_start=$(now)" >> "$OUT/run_info.txt"
python scripts/replay.py --file "$WORKLOAD" --rate "$RATE" > "$OUT/replay.log" 2>&1
echo "replay_end=$(now)" >> "$OUT/run_info.txt"
echo "[b1]     replay finished; waiting for the featurizer to drain the backlog..."

wait $SPID || true
echo "[b1] 5/5 stop featurizer"
# SIGTERM (not SIGINT): background jobs in a non-interactive shell ignore SIGINT.
kill -TERM $FPID 2>/dev/null || true
wait $FPID 2>/dev/null || true
echo "[b1] done -> $OUT"
