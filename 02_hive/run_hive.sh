#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Run ONE HiveQL file and save its output to 02_hive/results/<name>.txt
#
#   hive -S   silent: hide Hive's internal log chatter
#   hive -v   verbose: echo each SQL statement before its result
#             (so every result in the output is labelled by its query)
#
# Usage: bash run_hive.sh 02_basic_exploration.hql
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"
HERE="$PROJECT/02_hive"
NAME="${1%.hql}"
mkdir -p "$HERE/results"

# Hive's CLI and our spaced Windows path don't mix: run a copy from /tmp
cp "$HERE/$1" "/tmp/$1"
cd "$BIGDATA_HOME"                     # keeps derby.log out of the project

hive -S -v -f "/tmp/$1" 2>&1 \
  | grep -vE "^(SLF4J|WARNING|Hive Session ID|Logging initialized)|^$" \
  | tee "$HERE/results/$NAME.txt"

rm -f "/tmp/$1"
