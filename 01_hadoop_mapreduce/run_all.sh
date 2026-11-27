#!/usr/bin/env bash
# Run all five MapReduce jobs on Hadoop and save a copy of each result
# (with a header row) into 01_hadoop_mapreduce/results/ for the report.
set -euo pipefail
source "$(dirname "$0")/../setup/env.sh"
HERE="$PROJECT/01_hadoop_mapreduce"
mkdir -p "$HERE/results"

declare -A HEADER=(
  [job1_avg_balance_by_job]="job\tclients\tavg_balance"
  [job2_housing_by_education]="education\thousing_loan\tclients"
  [job3_contacts_by_month]="month\tcontacted\tsubscribed_yes\tsubscribed_no\tsuccess_rate_pct"
  [job4_duration_by_poutcome]="poutcome\tclients\tavg_duration_sec\tmin_sec\tmax_sec"
  [job5_age_vs_balance]="age_band\tclients\tmean_balance\tmedian_balance\tmin\tmax\tpct_negative"
)

for JOB in job1_avg_balance_by_job job2_housing_by_education job3_contacts_by_month \
           job4_duration_by_poutcome job5_age_vs_balance; do
  echo "=================================================================="
  bash "$HERE/run_job.sh" "$JOB"
  { echo -e "${HEADER[$JOB]}"; hdfs dfs -cat "/data/bank/mapreduce/$JOB/part-*"; } \
    > "$HERE/results/$JOB.tsv"
done
echo "=================================================================="
echo "Saved results to 01_hadoop_mapreduce/results/"
