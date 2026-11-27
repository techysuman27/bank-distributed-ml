#!/usr/bin/env python3
"""
Q1 - STREAM PROCESSING AND DATA AGGREGATION
Real-time average account balance and contact duration per job category,
re-displayed every time new transactions arrive.

Key idea: the code is an ordinary groupBy. Spark Structured Streaming treats
the stream as an UNBOUNDED TABLE that keeps growing. Each trigger it processes
only the NEW rows and merges them into the running aggregates it keeps as
STATE (per job: count, sum of balance, sum of duration). It never re-reads old data.

outputMode("complete") = print the whole updated result table every batch.
"""
import os

from pyspark.sql import functions as F

from common import (RESULTS, announce_ready, checkpoint, read_stream,
                    run_until_producer_done, spark_session)

spark = spark_session("stream-1-aggregate")
transactions = read_stream(spark)

by_job = (transactions
          .groupBy("job")
          .agg(F.count("*").alias("transactions"),
               F.round(F.avg("balance"), 2).alias("avg_balance"),
               F.round(F.avg("duration"), 1).alias("avg_duration_sec"))
          .orderBy(F.desc("transactions")))

# Sink 1: live console table (what you watch / screenshot)
console_q = (by_job.writeStream
             .queryName("live_by_job")
             .outputMode("complete")
             .format("console")
             .option("truncate", False)
             .option("numRows", 20)
             .option("checkpointLocation", checkpoint("stream_1_aggregate/console"))
             .trigger(processingTime="5 seconds")
             .start())

# Sink 2: in-memory table so we can save the final state for the report
memory_q = (by_job.writeStream
            .queryName("final_by_job")
            .outputMode("complete")
            .format("memory")
            .trigger(processingTime="5 seconds")
            .start())

announce_ready()
run_until_producer_done([console_q, memory_q])

final = spark.sql("SELECT * FROM final_by_job ORDER BY transactions DESC").toPandas()
os.makedirs(RESULTS, exist_ok=True)
final.to_csv(os.path.join(RESULTS, "stream1_final_by_job.csv"), index=False)
print("\n=== FINAL STATE after the whole stream ===")
print(final.to_string(index=False))
print(f"\nTotal transactions aggregated: {final['transactions'].sum()}")
spark.stop()
