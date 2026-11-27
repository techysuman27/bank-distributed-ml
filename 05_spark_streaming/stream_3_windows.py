#!/usr/bin/env python3
"""
Q3 - WINDOW OPERATIONS AND TREND ANALYSIS
Count of transactions and average balance per time window, at two sizes:
  * 10-second tumbling windows (= one simulated calendar month each)
  * 1-minute tumbling windows  (= six simulated months each)

Key ideas
* Windows are based on EVENT TIME (when the transaction happened, the
  `event_time` column), not on when Spark happened to receive it. A record
  that arrives late still lands in the window it belongs to.
* F.window("event_time", "10 seconds") assigns each row to a time bucket.
  Grouping by it is a STATEFUL aggregation: Spark keeps a running count/sum
  for every window and updates it as new rows (even late ones) arrive.
* No watermark here, so Spark keeps EVERY window's state forever, waiting for
  possible late data. Fine for 2 minutes, a memory leak over days. Q4 fixes that.
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F

from common import (HERE, RESULTS, announce_ready, checkpoint, read_stream,
                    run_until_producer_done, spark_session, stream_start)

spark = spark_session("stream-3-windows")
transactions = read_stream(spark)


def windowed(duration):
    return (transactions
            .groupBy(F.window("event_time", duration))
            .agg(F.count("*").alias("transactions"),
                 F.round(F.avg("balance"), 0).alias("avg_balance"),
                 F.round(100 * F.avg((F.col("y") == "yes").cast("int")), 1).alias("success_pct"),
                 F.sum("is_late").alias("late_rows"))
            .select(F.date_format("window.start", "HH:mm:ss").alias("window_start"),
                    F.date_format("window.end", "HH:mm:ss").alias("window_end"),
                    "transactions", "avg_balance", "success_pct", "late_rows",
                    F.col("window.start").alias("_ws"))
            .orderBy("_ws"))


snapshots = {}


def printer(label):
    def show(batch_df, batch_id):
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        snapshots[label] = pdf
        print(f"\n===== {label} windows | batch {batch_id} | {len(pdf)} windows so far "
              f"| {pdf.transactions.sum()} transactions =====", flush=True)
        print(pdf.drop(columns="_ws").tail(8).to_string(index=False), flush=True)
    return show


queries = []
for label, duration in [("10-second", "10 seconds"), ("1-minute", "1 minute")]:
    queries.append(windowed(duration).writeStream
                   .queryName(f"windows_{label.replace('-', '_')}")
                   .outputMode("complete")          # re-emit every window (counts can still change)
                   .foreachBatch(printer(label))
                   .option("checkpointLocation", checkpoint(f"stream_3_windows/{label}"))
                   .trigger(processingTime="5 seconds")
                   .start())

announce_ready()
run_until_producer_done(queries)

# --------------------------- trend analysis ---------------------------------
start = pd.Timestamp.fromtimestamp(stream_start())
months = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
w10 = snapshots["10-second"].copy()
w10["offset_s"] = (pd.to_datetime(w10["_ws"]) - start).dt.total_seconds().round().astype(int)
w10 = w10[(w10.offset_s >= 0) & (w10.offset_s < 120)]
w10["sim_month"] = [months[o // 10] for o in w10.offset_s]
w60 = snapshots["1-minute"].copy()

os.makedirs(RESULTS, exist_ok=True)
w10.drop(columns="_ws").to_csv(os.path.join(RESULTS, "stream3_windows_10s.csv"), index=False)
w60.drop(columns="_ws").to_csv(os.path.join(RESULTS, "stream3_windows_1min.csv"), index=False)

print("\n=== TREND ANALYSIS: 10-second windows (each = one simulated month) ===")
print(w10[["window_start", "sim_month", "transactions", "avg_balance", "success_pct", "late_rows"]].to_string(index=False))
print("\n=== 1-minute windows ===")
print(w60.drop(columns="_ws").to_string(index=False))
busiest = w10.loc[w10.transactions.idxmax()]
best = w10.loc[w10.success_pct.idxmax()]
print(f"\nBusiest window : {busiest.window_start} ({busiest.sim_month}) with {busiest.transactions} transactions, "
      f"success {busiest.success_pct}%")
print(f"Best conversion: {best.window_start} ({best.sim_month}) at {best.success_pct}% "
      f"on only {best.transactions} transactions")
print(f"Late rows that still landed in their correct (earlier) window: {int(w10.late_rows.sum())}")

BLUE, ORANGE, MUTED = "#2a78d6", "#eb6834", "#52514e"
plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.color": "#ecebe7", "axes.axisbelow": True, "figure.facecolor": "#fcfcfb",
                     "axes.facecolor": "#fcfcfb", "axes.titleweight": "bold"})
fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
axes[0].bar(w10.sim_month, w10.transactions, color=BLUE, width=0.6)
axes[0].set_title("Transactions per 10-second window")
axes[1].bar(w10.sim_month, w10.avg_balance, color=ORANGE, width=0.6)
axes[1].set_title("Average balance per 10-second window")
for ax in axes:
    ax.grid(axis="x", visible=False)
    ax.set_xlabel("simulated month (one 10 s window each)", color=MUTED)
fig.tight_layout()
img_dir = os.path.join(os.path.dirname(HERE), "docs", "images")
fig.savefig(os.path.join(img_dir, "stream_windows_10s.png"), dpi=110, bbox_inches="tight")
print("Chart saved: docs/images/stream_windows_10s.png")
spark.stop()
