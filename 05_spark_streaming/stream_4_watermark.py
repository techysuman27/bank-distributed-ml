#!/usr/bin/env python3
"""
Q4 - HANDLING LATE AND OUT-OF-ORDER DATA WITH WATERMARKING

The producer delivers ~4% of records late: 94 by 10 s and 86 by 40 s,
plus every chunk is shuffled (out of order).

WATERMARK = "the latest event time I've seen, minus an allowed lateness".
  withWatermark("event_time", "20 seconds") means:
    * records up to 20 s late are ACCEPTED and added to their correct window
    * records older than the watermark are DROPPED (their window is closed)
    * windows older than the watermark are FINALISED and their state is
      deleted from memory, so state stays bounded no matter how long the stream runs

We run the same 10-second window aggregation twice, side by side:
    A) WITH a 20 s watermark      B) WITHOUT a watermark
and compare: B accepts everything but must keep every window in memory
forever; A uses bounded memory and drops only records that are too late.
"""
import json
import os

from pyspark.sql import functions as F

from common import (HERE, RESULTS, announce_ready, checkpoint, read_stream,
                    run_until_producer_done, spark_session)

ALLOWED_LATENESS = "20 seconds"
spark = spark_session("stream-4-watermark")
transactions = read_stream(spark)


def agg(df):
    return (df.groupBy(F.window("event_time", "10 seconds"))
              .agg(F.count("*").alias("transactions"),
                   F.sum("is_late").alias("late_rows_accepted"),
                   F.sum((F.col("late_by_s") == 10).cast("int")).alias("late10_accepted"),
                   F.sum((F.col("late_by_s") == 40).cast("int")).alias("late40_accepted"),
                   F.round(F.avg("balance"), 0).alias("avg_balance")))


with_wm = agg(transactions.withWatermark("event_time", ALLOWED_LATENESS))
without_wm = agg(transactions)

final_wm, final_nowm = {}, {}


def upsert_wm(batch_df, batch_id):
    """update mode: each batch contains only the windows that CHANGED."""
    rows = batch_df.collect()
    for r in rows:
        final_wm[r.window.start] = r
    if rows:
        changed = ", ".join(f"{r.window.start:%H:%M:%S}(+{r.transactions})" for r in sorted(rows, key=lambda r: r.window.start)[:6])
        print(f"[with watermark] batch {batch_id}: {len(rows)} window(s) updated → {changed}"
              f"{' …' if len(rows) > 6 else ''}", flush=True)


def keep_all_nowm(batch_df, batch_id):
    for r in batch_df.collect():
        final_nowm[r.window.start] = r


q_wm = (with_wm.writeStream.queryName("with_watermark")
        .outputMode("update")
        .foreachBatch(upsert_wm)
        .option("checkpointLocation", checkpoint("stream_4_watermark/with"))
        .trigger(processingTime="5 seconds").start())
q_nowm = (without_wm.writeStream.queryName("without_watermark")
          .outputMode("update")
          .foreachBatch(keep_all_nowm)
          .option("checkpointLocation", checkpoint("stream_4_watermark/without"))
          .trigger(processingTime="5 seconds").start())

announce_ready()
progress_wm = []
run_until_producer_done([q_wm, q_nowm])

# ------------------------------- evaluation ----------------------------------
prog = json.load(open(os.path.join(RESULTS, "progress_with_watermark.json")))
prog_no = json.load(open(os.path.join(RESULTS, "progress_without_watermark.json")))
dropped = sum(p["stateOperators"][0].get("numRowsDroppedByWatermark", 0)
              for p in prog if p.get("stateOperators"))
state_wm = max((p["stateOperators"][0]["numRowsTotal"] for p in prog if p.get("stateOperators")), default=0)
state_wm_end = next((p["stateOperators"][0]["numRowsTotal"] for p in reversed(prog) if p.get("stateOperators")), 0)
state_no_end = next((p["stateOperators"][0]["numRowsTotal"] for p in reversed(prog_no) if p.get("stateOperators")), 0)

manifest = json.load(open(os.path.join(os.path.dirname(HERE), "data", "stream_chunks", "manifest.json")))
tot_wm = sum(r.transactions for r in final_wm.values())
tot_no = sum(r.transactions for r in final_nowm.values())
late_acc_wm = sum(r.late_rows_accepted for r in final_wm.values())
late10_acc = sum(r.late10_accepted for r in final_wm.values())
late40_acc = sum(r.late40_accepted for r in final_wm.values())
dropped_records = tot_no - tot_wm

print("\n=== Watermark progression (event time) ===")
print(f"{'batch':>5}  {'rows in':>7}  {'max event time':>15}  {'watermark':>9}  {'dropped':>7}  {'windows in state':>16}")
for p in prog:
    if not p.get("stateOperators") or p.get("numInputRows", 0) == 0:
        continue
    et = p.get("eventTime", {})
    print(f"{p['batchId']:>5}  {p['numInputRows']:>7}  {et.get('max', '')[11:19]:>15}  "
          f"{et.get('watermark', '')[11:19]:>9}  {p['stateOperators'][0].get('numRowsDroppedByWatermark', 0):>7}  "
          f"{p['stateOperators'][0]['numRowsTotal']:>16}")

print("\n=== RESULT: with vs without watermark ===")
print(f"Records sent by producer               : {manifest['source_rows']}  "
      f"(late: {manifest['late_10s']} by 10 s, {manifest['late_40s']} by 40 s)")
print(f"WITHOUT watermark  counted             : {tot_no}  (every late record accepted)")
print(f"WITH 20 s watermark counted            : {tot_wm}")
print(f"  → records dropped as too late        : {dropped_records}")
print(f"  late by 10 s (within the 20 s limit) : {late10_acc} of {manifest['late_10s']} accepted")
print(f"  late by 40 s (beyond the limit)      : {late40_acc} of {manifest['late_40s']} accepted, "
      f"{manifest['late_40s'] - late40_acc} dropped")
print(f"  on-time records dropped              : {dropped_records - (manifest['late_40s'] - late40_acc) - (manifest['late_10s'] - late10_acc)}")
print(f"Spark metric numRowsDroppedByWatermark : {dropped}  (counts PRE-AGGREGATED rows: Spark first "
      f"combines rows per partition+window, so one dropped 'row' can hold many records)")
print(f"Windows held in state at the end       : with watermark {state_wm_end} (peak {state_wm}) | "
      f"without watermark {state_no_end}")

json.dump({"sent": manifest["source_rows"], "late_10s": manifest["late_10s"], "late_40s": manifest["late_40s"],
           "counted_without_watermark": tot_no, "counted_with_watermark": tot_wm,
           "records_dropped": dropped_records, "late10_accepted": int(late10_acc), "late40_accepted": int(late40_acc),
           "spark_metric_numRowsDroppedByWatermark": dropped,
           "state_windows_end_with": state_wm_end, "state_windows_end_without": state_no_end},
          open(os.path.join(RESULTS, "stream4_watermark_summary.json"), "w"), indent=1)
spark.stop()
