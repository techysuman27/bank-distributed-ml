#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Data ingestion: copy bank.csv from the local file system into HDFS.
#
# Question: "Create a directory in HDFS and transfer the banking dataset from
#            the local system to the HDFS directory."
#
# HDFS layout used by the whole project:
#   /data/bank/raw/bank.csv          <- the raw, untouched dataset (this script)
#   /data/bank/mapreduce/<job>/      <- MapReduce job outputs
#   /user/hive/warehouse/...         <- Hive-managed tables (Phase 2)
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"

RAW_DIR=/data/bank/raw

echo "\$ hdfs dfs -mkdir -p $RAW_DIR"
hdfs dfs -mkdir -p "$RAW_DIR"

# Normally: hdfs dfs -put <local> <hdfs>. Our local path contains spaces,
# which Hadoop's path parser rejects, so we stream the file through stdin.
echo "\$ hdfs dfs -put -f - $RAW_DIR/bank.csv < data/raw/bank.csv"
hdfs dfs -put -f - "$RAW_DIR/bank.csv" < "$PROJECT/data/raw/bank.csv"

echo
echo "\$ hdfs dfs -ls $RAW_DIR"
hdfs dfs -ls "$RAW_DIR"

echo
echo "\$ hdfs dfs -cat $RAW_DIR/bank.csv | head -5"
hdfs dfs -cat "$RAW_DIR/bank.csv" 2>/dev/null | head -5 || true   # head closes the pipe early: expected

echo
echo "\$ hdfs fsck $RAW_DIR/bank.csv -files -blocks   (how HDFS stored it)"
hdfs fsck "$RAW_DIR/bank.csv" -files -blocks 2>/dev/null | grep -E "bytes|blk_|Total blocks|Status"
