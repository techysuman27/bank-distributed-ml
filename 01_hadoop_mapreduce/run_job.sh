#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Run ONE MapReduce job on the Hadoop cluster using Hadoop Streaming.
#
# Hadoop is written in Java, but Hadoop Streaming lets ANY program that
# reads stdin and writes stdout act as a mapper or reducer, here Python.
#
#   -files     ships mapper.py and reducer.py to every node that runs a task
#   -input     HDFS file(s) to read (split into blocks, one map task per split)
#   -output    HDFS folder for results (must NOT exist yet, so we delete it first)
#
# Usage: bash run_job.sh job1_avg_balance_by_job
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"

JOB="$1"
INPUT=/data/bank/raw/bank.csv
OUTPUT=/data/bank/mapreduce/$JOB
STREAMING_JAR="$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"

# -files cannot handle the spaces in our Windows path: stage the scripts in /tmp
STAGE=$(mktemp -d)
cp "$PROJECT/01_hadoop_mapreduce/jobs/$JOB/"{mapper,reducer}.py "$STAGE/"

hdfs dfs -rm -r -f -skipTrash "$OUTPUT" >/dev/null 2>&1

echo ">>> Submitting $JOB to YARN"
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="bank-$JOB" \
  -files "$STAGE/mapper.py,$STAGE/reducer.py" \
  -mapper  "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input   "$INPUT" \
  -output  "$OUTPUT" 2>&1 \
  | grep -E "Running job|map [0-9]+% reduce|completed successfully|Map input records|Map output records|Reduce input groups|Reduce output records|ERROR|Exception" \
  | sed 's/^.*INFO mapreduce.Job: //;s/^[[:space:]]*/    /'

rm -rf "$STAGE"

echo ">>> Output: hdfs dfs -cat $OUTPUT/part-*"
hdfs dfs -cat "$OUTPUT/part-*"
