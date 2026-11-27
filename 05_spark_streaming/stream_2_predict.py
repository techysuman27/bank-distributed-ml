#!/usr/bin/env python3
"""
Q2 - REAL-TIME MODEL PREDICTIONS
Every incoming transaction is scored by the model trained in Part 3
("will this client subscribe to a term deposit?").

Key ideas
* PipelineModel.load() restores the WHOLE pipeline: outlier caps, category
  indexes, one-hot encoders, assembler and the Random Forest. model.transform()
  works on a streaming DataFrame exactly as on a static one, so live data gets
  identical preprocessing (no training/serving skew).
* Scoring is STATELESS (each row is independent), so outputMode("append"):
  every row is emitted once, as soon as it's scored.
* foreachBatch hands us each micro-batch as a normal DataFrame, so we can print
  a summary, save predictions, or (in production) write to a database or alert queue.

Honest caveat: the brief asks us to stream bank.csv itself, which the model
was trained on. So "actual y" is shown for illustration only. The real
performance estimate is the held-out test set in Part 3 (AUC-PR 0.356).
"""
import os
import time

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common import (MODEL_PATH, RESULTS, announce_ready, checkpoint, read_stream,
                    run_until_producer_done, spark_session)

spark = spark_session("stream-2-predict")
model = PipelineModel.load(MODEL_PATH)
print("Loaded model stages:", [type(s).__name__ for s in model.stages], flush=True)

transactions = read_stream(spark)

scored = (model.transform(transactions)
          .select("txn_id", "event_time", "age", "job", "balance", "month", "contact", "poutcome",
                  F.round(vector_to_array("probability")[1], 3).alias("p_subscribe"),
                  F.when(F.col("prediction") == 1, "YES").otherwise("no").alias("predicted"),
                  F.col("y").alias("actual")))

os.makedirs(RESULTS, exist_ok=True)
OUT = os.path.join(RESULTS, "stream2_predictions.csv")
if os.path.exists(OUT):
    os.remove(OUT)
totals = {"rows": 0, "flagged": 0, "flagged_actual_yes": 0, "actual_yes": 0}
last_end = [time.time()]


def handle_batch(batch_df, batch_id):
    t0 = time.time()
    pdf = batch_df.toPandas()          # a micro-batch is small, safe to collect
    if pdf.empty:
        return
    flagged = pdf[pdf.predicted == "YES"]
    totals["rows"] += len(pdf)
    totals["flagged"] += len(flagged)
    totals["flagged_actual_yes"] += int((flagged.actual == "yes").sum())
    totals["actual_yes"] += int((pdf.actual == "yes").sum())
    pdf.to_csv(OUT, mode="a", header=not os.path.exists(OUT), index=False)

    print(f"\n========== Batch {batch_id}: {len(pdf)} transactions scored "
          f"| flagged YES: {len(flagged)} ({100 * len(flagged) / len(pdf):.0f}%) "
          f"| scored in {time.time() - t0:.1f}s, {t0 - last_end[0]:.1f}s since previous batch ==========",
          flush=True)
    print("Top 5 most likely subscribers in this batch (call these first):", flush=True)
    print(pdf.sort_values("p_subscribe", ascending=False)
             .head(5)[["txn_id", "age", "job", "month", "contact", "poutcome", "p_subscribe", "predicted", "actual"]]
             .to_string(index=False), flush=True)
    last_end[0] = time.time()


query = (scored.writeStream
         .queryName("live_predictions")
         .outputMode("append")
         .foreachBatch(handle_batch)
         .option("checkpointLocation", checkpoint("stream_2_predict"))
         .trigger(processingTime="5 seconds")
         .start())

announce_ready()
run_until_producer_done([query])

t = totals
print("\n=== STREAM SUMMARY ===")
print(f"Transactions scored      : {t['rows']}")
print(f"Flagged as likely YES    : {t['flagged']} ({100 * t['flagged'] / t['rows']:.1f}%)")
print(f"Actual YES among flagged : {100 * t['flagged_actual_yes'] / max(t['flagged'], 1):.1f}%  "
      f"(vs {100 * t['actual_yes'] / t['rows']:.1f}% base rate; illustrative only, see caveat)")
print(f"Predictions saved to     : 05_spark_streaming/results/stream2_predictions.csv")
spark.stop()
