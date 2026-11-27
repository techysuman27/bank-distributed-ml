# Phase 6 — Efficient data handling through data parallelism

> **One-line summary for the video:** "I compared partitioning strategies, computed
> aggregates in parallel (including a hand-written MapReduce inside Spark), trained a
> model on 1 to 16 partitions, monitored CPU and memory throughout, and used Spark's
> FAIR scheduler to manage concurrent jobs. The lesson: parallelism helps only up to
> the point where overhead and memory take over, and you find that point by measuring."

---

## 1. Where this phase sits
Phases 1–5 *used* parallelism implicitly. This phase **controls and measures** it.

```
 partitions ──► tasks (1 per partition per stage) ──► cores (4 slots) ──► combine partial results
   §1 choose        §2 compute in parallel              §4 monitor            §3 train · §5 schedule
```

## 2. Files
| File | What it is |
|---|---|
| `data_parallelism.ipynb` | The executed notebook (Colab-compatible; runs in ≈ 4–5 min) |
| `results/parallelism_metrics.json` | All measured numbers |
| `results/resource_samples.csv` | Every 0.5 s CPU/memory sample, tagged by section |
| `../docs/images/par_*.png` | Partition sizes, training vs partitions, resource timeline |

**Set-up note to say out loud:** the real file (4,521 rows) is one partition, too small to show
parallel effects. Timing experiments use a **synthetic ×100 copy (452,100 rows)**. All analytical
answers come from the real data.

## 3. Results by question

### Q1: Partitioning strategy
| Strategy | Empty partitions | Skew (largest ÷ average) | `groupBy(job)` time |
|---|---|---|---|
| **Round-robin `repartition(8)`** ← chosen | 0 | **1.00** | 0.42 s |
| Hash by job `repartition(8,"job")` | **2** | **2.56** | **0.24 s** (no shuffle) |
| Range by age `repartitionByRange(8,"age")` | 0 | 1.12 | 0.30 s |
| `coalesce(2)` | 0 | 1.00 | 0.21 s (fewest tasks) |

**Why round-robin, 2 partitions per core:** even partitions mean no straggler tasks, and 2× more
partitions than cores lets a fast core pick up the next task (load balancing).
**When hash by key wins:** for repeated aggregations or joins on that key. The plan shows **no `Exchange`**,
because rows with the same job are already together. The price is skew (only 12 job values → 2 empty partitions).

### Q2a: Average balance per job, in parallel
- Done two ways on 8 partitions: the DataFrame API, and a **hand-written MapReduce inside Spark**:
  `mapPartitions` (each partition computes its own `(sum, count)` per job) → `reduceByKey` (combine).
  The notebook prints partition 0's *own* partial results, so you can see data parallelism happening.
- Both agree with Phases 1–3 (retired 2,319.19 … blue-collar 1,085.16). The only difference is 0.01 for
  entrepreneur, the same round-half-up vs round-half-even effect seen between MapReduce and Hive.

### Q2b: "Top 5 age groups with the highest loan amounts"
**There's no loan-amount column.** `loan` and `housing` are yes/no flags. So: **number of loans held** per 5-year band:

| Age group | Clients | Personal | Housing | Total loans | Housing % |
|---|---|---|---|---|---|
| 30–34 | 990 | 171 | 636 | **807** | 64.2 |
| 35–39 | 818 | 100 | 514 | 614 | 62.8 |
| 40–44 | 638 | 101 | 414 | 515 | **64.9** |
| 45–49 | 565 | 83 | 312 | 395 | 55.2 |
| 25–29 | 415 | 59 | 247 | 306 | 59.5 |

People aged 30–44 carry the most loans, mainly mortgages (about 2 in 3 have a housing loan).

### Q3: Model training on partitioned data
- **Model:** Logistic Regression. Its loss gradient is a **sum over rows**, so each partition computes
  its part and Spark adds them with `treeAggregate`. It's naturally data-parallel, and it was within noise of
  the best model in Phase 4.
- **Results (361,600 training rows, 15 iterations, median of 3):**

| Partitions | 1 | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| Seconds | 3.71 | 3.27 | **2.90** | 5.40 | 4.46 |
| AUC-PR | 0.3576 | 0.3576 | 0.3576 | 0.3576 | 0.3576 |

  - **Same model quality at every partition count:** data parallelism is *exact* for LR.
  - **Best at 2–4 partitions (≈ cores); 8–16 are slower.** Each iteration pays per-task overhead, and
    with small tasks the overhead outweighs the gain.
  - **Honest noise warning:** the 1→4 speed-up was 1.28× in this run and 2.1× in an earlier run. Training
    takes only 3–5 s, so background load moves the numbers. The *pattern* repeated every time.
- **Caching:** 10 repeated passes ran **1.9× faster** cached (2.2× in another run). Surprise finding: Spark ML's
  `LogisticRegression` **auto-caches** uncached input, so an `lr.fit()` with vs without cache showed no difference.
- **Challenges and solutions:** iterative re-reads → cache; too many partitions → keep ≈ cores; stragglers →
  even round-robin partitions; class imbalance per partition → irrelevant, because gradients sum globally; driver
  combining gradients → `treeAggregate` + a compact 60-feature vector; fair timing → warm-up and medians.

### Q4: Resource monitoring
Tools: a **psutil** background sampler (per-core CPU and memory every 0.5 s), **Spark's REST API**
(`/api/v1/applications/<id>/executors`, `/stages`, `/storage/rdd`), and the **Spark UI** at http://localhost:4040.

| Observation | Number |
|---|---|
| CPU during parallel stages | Up to **100%, all 4 cores busy** |
| CPU during single-partition work / driver steps | Dips to **~25–30% (one core)** |
| Ubuntu VM memory peak | **3.57 of 4.0 GB**, so memory is the real constraint on this laptop |
| Spark JVM peak | 2.07 GB (heap 1.5 GB + JVM overhead); never shrinks |
| Cached 452k-row DataFrame | Only **14 MB** (columnar compression) of 650 MB storage memory |
| Garbage collection | 6.1% of task time (healthy; investigate above ~10%) |
| Work done | 915 stages, 4,292 tasks; most stages had 8 tasks, 188 had 1 |

### Q5: Task management and scheduling
| Experiment | Result |
|---|---|
| 4 preprocessing tasks: sequential vs concurrent | **No reliable gain**: 1.28×, 1.03×, 0.61× across three runs. Each job already uses all 4 cores |
| 1 long job + 3 short jobs: **FIFO vs FAIR** | Short jobs finished in **1.85 s with FAIR vs 4.75 s with FIFO (2.6× faster)**; the long job wasn't slowed down (4.75 vs 5.25 s) |

**How tasks were managed:** FAIR scheduler with a pool per task, so heavy jobs can't starve light ones;
`setJobGroup` labels, so jobs are trackable in the UI and cancellable as a group; a thread pool capped
at 4 = cores; one shared cached input; warm-up and medians for fair measurement.

## 4. The ideas you must be able to explain
1. **Partition → task → core.** A stage runs one task per partition; 4 cores run 4 tasks at a time.
   The slowest task (largest partition) decides when the stage ends.
2. **How many partitions?** 2–4× the cores is a common starting point. Too few leaves cores idle
   (we saw the 25% CPU dips); too many adds per-task overhead (we saw 8–16 run slower than 4).
3. **Skew** is the enemy of parallelism. Hash partitioning on a low-cardinality or unbalanced key creates it.
4. **Partial aggregation → shuffle → combine** is the universal pattern: MapReduce (Phase 1), Spark
   `groupBy` (Phase 3), LR gradients (`treeAggregate`), and our `mapPartitions` + `reduceByKey`.
5. **Cache what's reused, `unpersist` what isn't.** Iterative work benefits most.
6. **Throughput vs latency.** Concurrency doesn't add throughput when cores are already busy.
   FAIR scheduling improves *latency fairness* for short jobs.

## 5. For the video (part of the 2-min "Streaming & Data Parallelism" slot)
**Show:** the partition-sizes chart → the `explain()` output without `Exchange` → the training-vs-partitions
chart → the resource timeline → the FIFO vs FAIR table.
**Say:** why one partition is a problem, why round-robin ×2 per core, the U-shaped training curve
(more isn't always better), memory as the real constraint, and FAIR giving short jobs a 2.6× faster response.

## 6. Check yourself (likely interview questions)
1. **How does data parallelism improve performance?** The same operation runs on many partitions at once,
   and partial results are combined. The speed-up is bounded by cores, skew, shuffle cost and per-task overhead.
2. **`repartition` vs `coalesce`?** `repartition` does a full shuffle and can increase partitions or rebalance them. `coalesce` merges
   partitions without a full shuffle, so it can only decrease them and can't fix imbalance.
3. **What is data skew and how do you fix it?** Uneven partition sizes. Fixes: round-robin repartition, salting hot
   keys, adaptive query execution (AQE skew-join handling), or a better partition key.
4. **Why did more partitions make training slower?** Each LR iteration launches one task per partition and
   aggregates on the driver. With small partitions, scheduling and combine overhead outweigh the parallel gain.
5. **FIFO vs FAIR scheduler?** FIFO runs jobs in arrival order, so long jobs block later ones. FAIR shares slots
   among pools, giving short or interactive jobs quick responses alongside batch jobs.
6. **How would you scale this further in production?** A real cluster (YARN/Kubernetes) with dynamic allocation,
   partition sizes of ~100–200 MB, AQE enabled, columnar formats (Parquet) partitioned by date, monitoring through the
   Spark History Server / Prometheus, and memory sized from measured peaks.
