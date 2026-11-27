# Reflective Summary: Financial Forecasting Frontier (Distributed ML)

**Submitted by:** Suman Sadhukhan · **Repository:** https://github.com/techysuman27/bank-distributed-ml
**Project:** Distributed data processing and machine learning on bank marketing data
**Stack:** HDFS · YARN · MapReduce · Hive · Apache Spark (SQL, ML, Structured Streaming)
**Environment:** single-node Hadoop/Spark cluster on Ubuntu 24.04 (WSL2), 4 cores, 7.7 GB RAM laptop

---

## 1. What I built

A complete pipeline that follows one dataset from storage to real-time action:

1. **Storage and batch querying:** loaded `bank.csv` into HDFS, wrote five MapReduce jobs in Python (Hadoop Streaming), and modelled the data as a Hive table queried with HiveQL.
2. **Exploratory analysis:** a PySpark notebook covering DataFrame operations, a UDF, Spark SQL and an inspection of Spark's physical execution plan.
3. **Predictive modelling:** a Spark ML pipeline comparing four classifiers, tuned with cross-validation and saved as a single `PipelineModel`.
4. **Real-time processing:** a simulated live feed and four Structured Streaming apps for live aggregation, live scoring with the saved model, event-time windows, and watermarking for late data.
5. **Data parallelism:** experiments on partitioning strategies, training on different partition counts, resource monitoring and job scheduling.

## 2. Challenges faced and how I solved them

**Environment and infrastructure**
- **Limited memory.** A Docker-based multi-container cluster would have needed 6–8 GB. I installed Hadoop, Hive and Spark natively in WSL as a single-node cluster with small YARN containers instead. Memory remained the binding constraint throughout: monitoring showed the Ubuntu VM peaking at 3.57 of 4.0 GB.
- **Daemons dying silently.** Hadoop services stopped whenever the terminal session closed. The NameNode log showed `SIGHUP`, so I started the daemons with `setsid`, detaching them from the session as a real service would be.
- **Version incompatibilities.** Hive 3.1.3's old Guava library conflicts with Hadoop 3.3, and PySpark 3.5 still imports `distutils`, which Python 3.12 removed. Each needed a targeted fix (swapping the jar, adding `setuptools`).
- **Hive "return code 2".** The console gave no useful message. The real error, `OutOfMemoryError`, was only in `/tmp/<user>/hive.log`: Hive's CLI starts with a 256 MB heap and runs small jobs inside it. Lesson: read the log, not the console.

**The hardest bug: a jumping clock.** Streaming batches arrived in bursts about 25 seconds apart instead of every 5. I first suspected Spark, but its per-batch metrics showed processing took under 2 seconds. The producer log showed files arriving on time. Spark's own log then had timestamps going *backwards*, and a small test confirmed the Ubuntu clock jumped forward 24 seconds every 10 seconds. The root cause was a Windows clock running 24 seconds fast, with Ubuntu's time service and WSL repeatedly overriding each other. Since windows and watermarks depend entirely on time, this would have silently corrupted the streaming results. Fixing it taught me to diagnose systematically, ruling out one layer at a time with evidence.

**Machine learning pitfalls**
- **A metric that looked impossible.** A decision tree scored AUC 0.465, worse than random. Spark's `rawPrediction` column holds raw leaf *counts* for trees, not scores. Evaluating on `probability` fixed it. A result below random means the measurement is broken, not the model.
- **Data leakage.** Call `duration` boosts AUC-PR from 0.36 to 0.53, but it's only known after the call ends. I excluded it from the deployable model and kept the comparison as a documented lesson.
- **Class imbalance.** Only 11.5% of clients subscribe, so a useless "always no" model is 88.4% accurate. I used class weights and judged models by AUC-PR, precision and recall.
- **Noisy small-sample results.** With 105 positive cases in the test set, tuning didn't improve the test score, and the "best" model changed with the data split. I reported this honestly instead of choosing whichever number looked best.
- **A model saved in the wrong place.** A path without `file://` silently went to HDFS, the default file system. Explicit schemes everywhere fixed it.

**Data limitations.** The dataset has no year column (so a true year-over-year trend is impossible) and no loan amounts (only yes/no flags). In both cases I answered the closest measurable question (the month-over-month trend; loan counts and rates by age group) and stated the limitation clearly.

## 3. Learning outcomes

1. **How distributed systems fit together.** HDFS stores, YARN allocates resources, MapReduce and Hive process in batches, and Spark processes in memory. I can explain what each layer does and why the next one was invented.
2. **One pattern behind everything.** *Partial aggregation → shuffle → combine* appears in hand-written MapReduce, Hive's compiled queries, Spark's `groupBy` plan, the gradient sums in logistic regression, and streaming state.
3. **Distribution has a cost.** Five MapReduce jobs took 213 seconds on a 367 KB file that a Unix pipe handles in under one second. In the parallelism experiments, 8–16 partitions trained *slower* than 4. Distributed tools pay off at scale; below that, overhead dominates.
4. **Streaming concepts in practice:** event time vs processing time, output modes, checkpoints, and the watermark trade-off between completeness and bounded memory. I verified this precisely: all 94 records that were 10 s late were accepted, 71 of 86 that were 40 s late were dropped, and no on-time record was lost.
5. **Production-minded ML:** one saved pipeline for training and serving (no skew), stratified splits, cross-validation without touching the test set, and business-oriented evaluation (the top 20% of ranked clients contain 55% of subscribers).
6. **Engineering habits:** test MapReduce logic locally with Unix pipes before using the cluster; cross-check results across tools; measure before optimising; and treat surprising numbers as bugs until proven otherwise.

## 4. How the system could be extended for production

- **Infrastructure:** a multi-node cluster (YARN or Kubernetes) with HDFS replication factor 3, a MySQL/PostgreSQL Hive metastore, and data stored as partitioned Parquet instead of CSV.
- **Streaming:** Kafka as the source; predictions written to a database or alerting topic via `foreachBatch`; checkpoints on HDFS/S3; RocksDB state store for large state.
- **Model:** train on the full 45,000-row dataset; tune the decision threshold to the bank's cost of a call vs the value of a deposit; schedule retraining and monitor drift.
- **Operations:** Spark History Server and Prometheus/Grafana for monitoring; adaptive query execution; resources sized from measured peaks.
