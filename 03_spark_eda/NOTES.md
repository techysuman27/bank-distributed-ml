# Phase 3 — Exploratory Data Analysis with Apache Spark

> **One-line summary for the video:** "I used PySpark to explore the data
> straight from HDFS: DataFrame operations, a UDF, Spark SQL and charts. Spark
> keeps data in memory and optimises the whole query plan, so it answers in
> seconds what took MapReduce minutes. The findings directly shaped the
> machine-learning model."

---

## 1. Where this phase sits

```
 HDFS /data/bank/raw/bank.csv
        │  spark.read.csv(schema=…)        ← same file MapReduce and Hive used
        ▼
 Spark DataFrame (cached in memory)
        │  filter · groupBy · UDF · Spark SQL · toPandas → charts
        ▼
 Insights ──────────────► decisions for the ML model (Phase 4)
```

**Why Spark after MapReduce and Hive?**

| | MapReduce / Hive | Spark |
|---|---|---|
| Between steps | Writes to **disk** | Keeps data in **memory** |
| Planning | One job at a time | Optimises the **whole chain** (Catalyst) before running |
| Execution | Runs immediately | **Lazy**: transformations build a plan; actions run it |
| APIs | Java/streaming scripts, or SQL | DataFrames + SQL + ML + Streaming in **one** engine |
| This project | 5 jobs ≈ 213 s, 7 Hive files ≈ 245 s | Whole notebook (~30 queries + 4 charts) ≈ **49 s**, including Spark start-up |

## 2. Files

| File | What it is |
|---|---|
| `spark_eda.ipynb` | The notebook, **already executed** (outputs saved inside, so it can be submitted as-is) |
| `../docs/images/eda_*.png` | Charts saved by the notebook (reused in the README and slides) |
| `../setup/run_notebook.sh` | Re-executes any notebook top-to-bottom: `bash setup/run_notebook.sh 03_spark_eda/spark_eda.ipynb` |

The notebook also runs **in Google Colab** unchanged: it detects Colab, installs
PySpark and downloads the CSV itself. Locally it reads from HDFS.

## 3. Map of questions → notebook sections → Spark feature

| Brief question | § | Spark feature shown |
|---|---|---|
| Load, show rows, schema, summary | 1 | Explicit `StructType` schema, `cache()`, `summary()` |
| Filter balance > 1000 | 2 | `filter` (a lazy transformation) |
| Month → quarter column | 2 | `create_map` lookup + `ceil` (JVM-native, no Python) |
| Avg balance & median age per job | 3 | `percentile_approx`, a distributed approximate median |
| Subscribers per marital status | 3 | Conditional sum `sum((y=='yes').cast('int'))` |
| UDF for age groups | 4 | `@F.udf`, plus a **built-in `when()` equivalent** and why it's better |
| Subscription rate per education | 5 | Rate = average of a 0/1 flag |
| Top-3 jobs by default rate | 5 | `orderBy(desc).show(3)` |
| `job_marital`, uppercase `contact` | 6 | `concat_ws`, `upper` |
| To Pandas + bar chart by job | 7 | `toPandas()`, and the **aggregate-first** pattern |
| Busiest month and its success rate | 8 | Two-panel chart (no dual axis) |
| Duration: subscribed vs not | 8 | Mean and median by target |
| Age–balance correlation | 9 | `df.stat.corr` (Pearson) + `ml.stat.Correlation` (Spearman) |
| Credit defaults | 10 | Proportions + chart |
| Contact method success | 11 | Group + rate |
| Spark SQL with a temporary view | 12 | `createOrReplaceTempView` + SQL window function |
| *(extra)* How Spark ran it | 13 | `explain()`, the physical plan, partitions |

## 4. Five Spark ideas you should be able to explain

1. **Lazy evaluation.** `df.filter(...)` returns instantly because nothing ran yet; it only added
   a step to the plan. `count()` / `show()` are **actions** that execute the plan.
   This lets Spark optimise the whole chain (e.g. drop unused columns early).
2. **`cache()`.** The first action reads HDFS and keeps the DataFrame in memory. Every later
   query reads from RAM (`InMemoryTableScan` in the plan) instead of re-reading the file.
3. **Partitions and the shuffle.** A `groupBy` runs as *partial aggregation inside each
   partition → **shuffle** (`Exchange hashpartitioning`) → final aggregation*. This is the same
   map → shuffle → reduce as Phase 1, with a free automatic "combiner".
4. **UDFs are a last resort.** A Python UDF ships every row JVM → Python → JVM and is a
   black box to the optimizer. The built-in `F.when()` version gave identical results (0 mismatches)
   and stays in the JVM.
5. **`toPandas()` / `collect()` bring data to ONE machine (the driver).** Aggregate in
   Spark first, then convert the small result. Converting 4,521 rows is fine; 400 million would crash.

**Honest caveat to mention:** the plan showed **1 input partition**. Spark splits files
into ≤128 MB partitions, and ours is 367 KB, so the scan used a single core and only
the post-shuffle stages (8 partitions) ran in parallel. That's the *right* call at
this size, and Phase 6 (data parallelism) controls partitioning explicitly.

## 5. Findings, and what each one means for the model

| Finding | Number | → Modelling decision |
|---|---|---|
| Imbalanced target | 11.5% yes | Use AUC / precision / recall, not accuracy (always-"no" = 88.5%) |
| Previous success | 64.3% vs 9.1% | Keep `poutcome`: strongest signal |
| Bad call timing | May: 31% of calls, 6.7% success; Mar/Sep/Oct/Dec 33–46% | Keep `month` (one-hot) |
| Age extremes | >60: 37.8%, <30: 15.4%, 30–60: 10.2% | Keep `age` |
| Duration leak | 553 s vs 226 s | **Exclude** `duration` from the realistic model |
| Skewed balance | Mean 1,423, median 444, max 71,188 | Cap outliers before training |
| Age ⟂ balance | Pearson 0.084, Spearman 0.076 | No redundancy between them |
| `pdays = -1` sentinel | 3,705 rows = exactly the `poutcome=unknown` rows | Add a `was_contacted_before` flag |
| `contact = unknown` | 4.6% vs ~14% | Keep "unknown" as its own category |
| Credit default | 1.7%, same subscription rate | Weak feature |

## 6. Problems hit

| Problem | Cause | Fix |
|---|---|---|
| `ModuleNotFoundError: distutils` | PySpark 3.5 imports `distutils`, which Python 3.12 removed | Add `setuptools` to `requirements.txt` (it provides a drop-in `distutils`) |
| "hostname resolves to a loopback address" warnings | WSL's network setup | `export SPARK_LOCAL_IP=127.0.0.1` in `setup/env.sh` |

## 7. For the video (2.5 min slot: "Exploratory Analysis with Spark")

**Show on screen:** the notebook. Scroll through §1 (schema and `cache`), §4 (UDF vs `when`),
the monthly two-panel chart (§8), and §13 (`explain()` output). If you run it live,
open the Spark UI at http://localhost:4040 → *Jobs* and *SQL* tabs.

**Say (in your own words):**
- Spark reads the same HDFS file; with an explicit schema there's no extra inference pass.
- Lazy evaluation and caching: the plan runs only on actions, and repeated queries hit memory.
- One strong insight: the bank calls most in May, when success is lowest.
- Another: previous success means 64% conversion, and duration is a leak.
- Point at the plan: partial aggregate → Exchange (shuffle) → final aggregate. It's distributed by design.

## 8. Check yourself (likely interview questions)

1. **Why is Spark preferred for large-scale analysis?** In-memory processing, whole-plan
   optimisation (Catalyst), lazy evaluation, and one engine for SQL, ML and streaming.
2. **Transformation vs action?** Transformations (filter, groupBy) are lazy and return a new DataFrame.
   Actions (count, show, collect) trigger execution.
3. **What's a shuffle and why is it expensive?** Redistributing rows across partitions by key.
   It involves serialisation, disk and network. `groupBy`, `join` and `orderBy` cause them.
4. **Why avoid Python UDFs?** Row-by-row serialisation between the JVM and Python, and the optimizer can't see inside them.
5. **Why `percentile_approx` instead of an exact median?** An exact median needs a global sort;
   the approximate version needs one pass with bounded memory and a tiny error.
6. **Danger of `toPandas()`?** It collects everything to the driver, which can cause out-of-memory on big data. Aggregate first.
7. **Pearson vs Spearman?** Pearson measures linear association and is outlier-sensitive. Spearman works on ranks
   (monotonic relationships) and is robust to skew, which suits `balance`.
