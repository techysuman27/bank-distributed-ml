#!/usr/bin/env bash
# Run all four streaming demos one after another (~3.5 min each).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
for APP in stream_1_aggregate stream_2_predict stream_3_windows stream_4_watermark; do
  echo "=================== $APP ==================="
  bash "$HERE/run_demo.sh" "$APP"
done
