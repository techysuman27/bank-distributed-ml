#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Test a MapReduce job WITHOUT Hadoop, using a plain Unix pipeline:
#
#     cat data | mapper | sort | reducer
#        |         |       |       |
#      input      MAP   SHUFFLE  REDUCE
#
# This is exactly what Hadoop Streaming does, except Hadoop runs many
# mappers in parallel on different blocks, and does the sort across machines.
# Always test this way first: bugs are found in seconds, not minutes.
#
# Usage: bash test_local.sh job1_avg_balance_by_job
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"
JOB_DIR="$PROJECT/01_hadoop_mapreduce/jobs/$1"

cat "$PROJECT/data/raw/bank.csv" \
  | python3 "$JOB_DIR/mapper.py" \
  | sort \
  | python3 "$JOB_DIR/reducer.py"
