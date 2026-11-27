#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Run the whole Hive part in order.
# Step 0 stages a COPY of the raw file, because LOAD DATA INPATH moves the
# file into Hive's warehouse, and we want /data/bank/raw/bank.csv untouched.
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"
HERE="$PROJECT/02_hive"

echo "== Staging a copy of the raw file for Hive =="
hdfs dfs -mkdir -p /data/bank/staging
hdfs dfs -cp -f /data/bank/raw/bank.csv /data/bank/staging/bank.csv

for f in 01_create_database_and_table.hql 02_basic_exploration.hql \
         03_filter_and_sort.hql 04_aggregation_and_grouping.hql \
         05_complex_queries.hql 06_correlation_trend_anomaly.hql \
         07_advanced_analysis.hql; do
  echo
  echo "####################  $f  ####################"
  bash "$HERE/run_hive.sh" "$f"
done

echo
echo "== Where Hive stored the table in HDFS =="
hdfs dfs -ls /user/hive/warehouse/banking_data.db/client_info
