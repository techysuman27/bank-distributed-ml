#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Run ONE streaming app end-to-end:
#   1. clear the landing folder and that app's checkpoint (fresh demo)
#   2. start the Spark streaming app in the background
#   3. once it prints READY, start the producer (≈ 3 min of simulated stream)
#   4. wait for the app to drain the stream and stop
# Logs: 05_spark_streaming/results/<app>.log and producer_<app>.log
#
# Usage: bash 05_spark_streaming/run_demo.sh stream_1_aggregate
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"
APP="$1"
HERE="$PROJECT/05_spark_streaming"
STREAM="$HOME/bigdata/stream"
mkdir -p "$HERE/results"

rm -rf "$STREAM/landing" "$STREAM/checkpoints/$APP"
mkdir -p "$STREAM/landing"

cd "$HERE"
python -u "$APP.py" > "results/$APP.log" 2>&1 &
APP_PID=$!

until grep -q "READY" "results/$APP.log"; do
  kill -0 $APP_PID 2>/dev/null || { echo "App died:"; tail -20 "results/$APP.log"; exit 1; }
  sleep 1
done
echo "[$APP] ready, starting producer"

python -u producer.py | tee "results/producer_$APP.log"
wait $APP_PID
echo "[$APP] finished, log: 05_spark_streaming/results/$APP.log"
