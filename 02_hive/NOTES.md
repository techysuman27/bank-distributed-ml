# Phase 2 — SQL on Hadoop with Hive

> **One-line summary for the video:** "Hive puts a SQL table on top of files in
> HDFS. I created the `banking_data` database and `client_info` table, loaded the
> CSV, and answered every analysis question in HiveQL. Behind the scenes Hive
> compiles each query into the same MapReduce jobs I wrote by hand in Phase 1."

---

## 1. Where this phase sits

```
            Phase 1 (by hand)                         Phase 2 (Hive)
  ┌─────────────────────────────────┐      ┌──────────────────────────────────────┐
  │ mapper.py + reducer.py          │      │ SELECT job, AVG(balance)             │
  │ ~40 lines of Python per question│      │ FROM client_info GROUP BY job;       │
  └───────────────┬─────────────────┘      └──────────────────┬───────────────────┘
                  │                                           │ Hive compiler
                  ▼                                           ▼
          MapReduce job on YARN  ◄──────── same engine ──────── MapReduce job
                  │                                           │
                  └────────────── reads files in HDFS ────────┘
```

**Why Hive was invented (Facebook, 2008):** analysts knew SQL, not Java/MapReduce.
Hive lets them query petabytes in HDFS with SQL. Same engine, roughly 10× less code.

## 2. The two halves of a Hive table

| | Where it lives | What it is |
|---|---|---|
| **Data** | HDFS: `/user/hive/warehouse/banking_data.db/client_info/bank.csv` | The same plain CSV text, untouched |
| **Metadata** | Metastore (Derby DB in `~/bigdata/metastore_db`) | Table name, column names and types, delimiter, file location |

**Schema-on-read:** a normal database checks data against the schema when you *write*
(insert) it. Hive applies the schema when you *read* (query) it. Loading is
instant (just a file move), but a malformed row only shows up as `NULL` at query time.

**Managed vs external tables** (classic interview question):
- `CREATE TABLE` (what we used) is a **managed** table: Hive owns the files. `DROP TABLE` deletes the data too.
- `CREATE EXTERNAL TABLE ... LOCATION '/data/...'` is an **external** table: Hive only owns the metadata. `DROP TABLE` leaves the files alone. Use it when other tools (MapReduce, Spark) share the files.

**`LOAD DATA INPATH` moves the file** (it doesn't copy it). That's why `run_all.sh` first copies
`/data/bank/raw/bank.csv` to `/data/bank/staging/`. Otherwise Hive would "steal"
the raw file that the MapReduce jobs read.

## 3. Files in this folder

| File | Questions answered |
|---|---|
| `01_create_database_and_table.hql` | Create `banking_data`, create `client_info` with typed columns, load data, `DESCRIBE` |
| `02_basic_exploration.hql` | Total client count, first 10 rows |
| `03_filter_and_sort.hql` | Married with a personal loan; top 10 balances |
| `04_aggregation_and_grouping.hql` | Average age per job; credit defaults per education |
| `05_complex_queries.hql` | Top 5 jobs by balance with subscription %; busiest month and its success rate |
| `06_correlation_trend_anomaly.hql` | `CORR(age, balance)`; monthly trend (see the limitation below); z-score anomalies |
| `07_advanced_analysis.hql` | Subscription rate by `poutcome`; call duration, yes vs no |
| `run_hive.sh` / `run_all.sh` | Run one file / all files and save output to `results/` |

## 4. SQL techniques worth knowing

| Technique | Where | Why |
|---|---|---|
| `AVG(IF(y='yes',1,0))` | 05, 06, 07 | **A rate is the average of a 0/1 flag.** One pass, no sub-query |
| `CORR(a, b)` | 06 | Built-in Pearson correlation |
| `LAG(x) OVER (ORDER BY …)` | 06 | **Window function**: look at the previous row without a self-join |
| `SUM(x) OVER ()` | 06 | Grand total on every row, for "% share" columns |
| `WITH stats AS (…)` | 06 | CTE: compute per-group mean and std once, then JOIN back to each row for z-scores |
| `PERCENTILE(col, 0.5)` | 06, 07 | Exact median (fine for integers at this size) |
| `skip.header.line.count` | 01 | Table property so the CSV header row isn't read as data |
| `credit_default` rename | 01 | `default` is a reserved word in HiveQL |

## 5. Results and what they mean

**Basics:** 4,521 clients. **453** are married *and* have a personal loan.
The top balance is a **retired, married client with €71,188**, far above #2 (€42,045).

**Average age per job:** retired 61.9 (obviously), student 26.8; most jobs cluster at 38–42.

**Credit defaults by education:** secondary 46, tertiary 17, primary 10, unknown 3 (76 in total, only 1.7% of clients).
Secondary leads mostly because it's the largest group (2,306 clients).

**Top 5 jobs by average balance, with subscription %:**

| Job | Avg balance | Subscribed |
|---|---|---|
| retired | 2,319 | **23.5%** |
| housemaid | 2,084 | 12.5% |
| management | 1,767 | 13.5% |
| entrepreneur | 1,645 | 8.9% |
| student | 1,544 | **22.6%** |

Retired clients and students subscribe about **2× the 11.5% average**. Those are the two ends of
the age range, a pattern Spark EDA and the ML model will confirm.

**Busiest month:** May has 1,398 contacts (31% of all calls) with only a **6.65%** success rate, the lowest of all months.

**Correlation of age and balance: r = 0.084.** That's practically **no linear relationship**.
This seems to contradict Phase 1 (balance rose with age band), but it doesn't. The *mean*
by band rises because of a few very rich older clients, while most clients of any age have
modest balances. A low r with a rising group mean is typical of skewed data.

**Trend (data limitation, important to say honestly):** the question asks for a
*year-over-year* trend, but **bank.csv has no year column**. The original UCI data
spans May 2008 to Nov 2010, but this file is a shuffled 10% sample, so the year
can't be recovered. Instead we show the **month-over-month seasonal trend** with
`LAG()`. Contacts jump from 293 in April to 1,398 in May (+1,105), stay high
through August, and collapse in Mar/Sep/Oct/Dec, which are exactly the months with 33–46% success.

**Anomalies in balance by education:**

| Education | Mean | Median | Std | Outliers (\|z\|>3) |
|---|---|---|---|---|
| tertiary | 1,775 | 584 | 3,459 | 35 |
| unknown | 1,701 | 574 | 2,973 | 4 |
| primary | 1,412 | 405 | **3,711** | 6 |
| secondary | 1,197 | 386 | 2,419 | 53 |

- In every group the **mean is 3–4× the median**, so balances are extremely right-skewed.
- **Primary** education has the *highest standard deviation* despite a lower mean. That's
  driven by one client: a retired person with primary education and €71,188, a **z-score of 18.8**.
  That's the single biggest anomaly in the dataset.
- 98 clients sit more than 3 standard deviations from their group mean. We'll have to deal with
  these outliers before modelling (Phase 4).

**Previous outcome → current success:**

| poutcome | Subscription rate |
|---|---|
| **success** | **64.3%** |
| other | 19.3% |
| failure | 12.9% |
| unknown (never contacted) | 9.1% |

A client who said yes last time is **7× more likely** to say yes again. This is the
strongest single signal so far.

**Duration:** subscribers talked for **552.7 s (9.2 min)** on average, versus 226.3 s (3.8 min) for non-subscribers.
As warned in Phase 0, this is a *result* of the call, not something known beforehand.
It's great for analysis but a **leakage** risk for prediction (Phase 4).

## 6. Cross-checking against MapReduce (verify across tools)

| Metric | MapReduce (Phase 1) | Hive (Phase 2) |
|---|---|---|
| Total clients | 4,521 | 4,521 ✅ |
| Retired avg balance | 2,319.19 | 2,319.19 ✅ |
| May contacts / success | 1,398 / 6.65% | 1,398 / 6.65% ✅ |
| Entrepreneur avg balance | 1,645.**12** | 1,645.**13** ⚠️ |

The last row isn't a bug. The exact value is 1645.125. Python's float formatting
rounded it down, while Hive's `ROUND()` rounds halves up. Lesson: **when two tools disagree
in the last digit, check the rounding rules before suspecting the logic.**

## 7. Problem we hit

| Problem | Root cause | Fix |
|---|---|---|
| `FAILED: return code 2 … MapRedTask` | `OutOfMemoryError: Java heap space`. In local mode the MapReduce job runs inside the Hive CLI's JVM, which defaults to only 256 MB | Set `HADOOP_HEAPSIZE=1024` in `hive-env.sh` (now in `setup/02_install_hive.sh`) |

How we found it: the console only says "return code 2". The real error is in
**`/tmp/<user>/hive.log`**. *Always read the log, not just the console.*

## 8. How to run (and take screenshots)

```bash
cd "$PROJECT"
bash setup/start_services.sh
bash 02_hive/run_all.sh                          # everything, ~4 min
bash 02_hive/run_hive.sh 07_advanced_analysis.hql  # just one file
hive                                             # interactive shell, nice for the video:
  hive> USE banking_data;
  hive> SELECT poutcome, ROUND(100*AVG(IF(y='yes',1,0)),2) FROM client_info GROUP BY poutcome;
```
Show http://localhost:9870 → Browse → `/user/hive/warehouse/banking_data.db/client_info`
to prove the "table" is just a CSV file in HDFS.

## 9. Check yourself (likely interview questions)

1. **Where does Hive store data vs metadata?** Data is in HDFS. Schema and location are in the metastore (an RDBMS).
2. **Managed vs external table?** Managed: Hive owns the files, and DROP deletes them. External: DROP removes only the metadata.
3. **What is schema-on-read?** The schema is applied when querying, not when loading. Loads are fast and bad rows become NULL.
4. **How does Hive execute a GROUP BY?** It compiles to MapReduce (or Tez/Spark): map emits (key, value), shuffle groups by key, reduce aggregates.
5. **Why is `ORDER BY` expensive in Hive?** A total order forces all data through a single reducer. `SORT BY` sorts per reducer only.
6. **When would you NOT use Hive?** Low-latency or row-level lookups and updates. It's built for batch analytics over large scans.
7. **Why is a correlation of 0.08 consistent with "balance rises with age"?** Correlation measures linear association across *all* points. A few extreme values raise group means without making the overall relationship linear.
