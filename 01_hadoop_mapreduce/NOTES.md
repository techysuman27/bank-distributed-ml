# Phase 1 — Data ingestion (HDFS) and batch processing (MapReduce)

> **One-line summary for the video:** "I loaded the dataset into HDFS and wrote
> five MapReduce jobs in Python using Hadoop Streaming. Each job is a mapper
> that emits key/value pairs and a reducer that aggregates them per key, and
> each ran as a distributed job on YARN."

---

## 1. Where this phase sits in the project

```
 ┌──────────┐   ingest   ┌──────────┐   MapReduce   ┌───────────────────────┐
 │ bank.csv │ ─────────► │   HDFS   │ ────────────► │ /data/bank/mapreduce/ │
 │ (local)  │            │ /data/.. │   (YARN)      │  job1 … job5 results  │
 └──────────┘            └──────────┘               └───────────────────────┘
                              │
                              └──► Phase 2: Hive reads the SAME HDFS file with SQL
```

**Why this order?** Data must be *in* the distributed system before anything can
process it. MapReduce comes first because it's the foundation: Hive (next
phase) literally turns your SQL into MapReduce jobs. Once you've felt how
verbose MapReduce is, you'll understand *why* Hive and then Spark were invented.

## 2. Files in this folder

| File | What it does |
|---|---|
| `ingest_to_hdfs.sh` | Creates `/data/bank/raw` in HDFS, uploads `bank.csv`, shows the block report |
| `jobs/jobN_*/mapper.py` | **Map**: reads raw CSV lines, emits `key<TAB>value` |
| `jobs/jobN_*/reducer.py` | **Reduce**: receives lines sorted by key, aggregates each group |
| `test_local.sh` | Runs a job as `cat \| mapper \| sort \| reducer`, with no Hadoop needed |
| `run_job.sh` | Submits one job to YARN via **Hadoop Streaming** |
| `run_all.sh` | Runs all 5 jobs and saves results to `results/*.tsv` |

## 3. How MapReduce actually works (job 1 traced by hand)

Question: *average balance per job type.*

```
 INPUT SPLITS (HDFS blocks)     MAP (in parallel)          SHUFFLE & SORT (by key)      REDUCE (per key)
 ─────────────────────────      ──────────────────         ────────────────────────     ─────────────────
 30,unemployed,...,1787,...  →  unemployed   1787     ┐     admin.      1226           admin.  478  1226.74
 33,services,...,4789,...    →  services     4789     │     admin.       -45     →     ...
 35,management,...,1350,...  →  management   1350     ├──►  ...                        management 969 1766.93
 30,management,...,1476,...  →  management   1476     │     management  1350     →     ...
 ...                            ...                   ┘     management  1476
                                                            ...
```

1. **Input split:** HDFS hands each map task a chunk of the file. Our 367 KB file is
   one block, but Hadoop still started **2 map tasks** (you saw `map 50%` in job 2).
2. **Map:** stateless. Each line is processed on its own, which is why it can run
   on 1,000 machines at once with no coordination.
3. **Shuffle & sort:** the framework's job, not yours. All pairs with the same key
   are routed to the same reducer, already sorted. This is the expensive network step.
4. **Reduce:** because input is sorted, the reducer just watches for the key to change.

**Hadoop Streaming** is what lets us write the mapper and reducer in Python:
Hadoop pipes each line into the script's **stdin** and reads results from its **stdout**.
That's why `cat file | mapper | sort | reducer` gives the *identical* answer, and
why we always test that way first.

## 4. The five jobs, their design trick, and what they found

| # | Question | Key → Value | Design trick |
|---|---|---|---|
| 1 | Avg balance per job | `job → balance` | Running total + count, emitted when the key changes |
| 2 | Housing loan yes/no per education | `education\|housing → 1` | **Composite key** + "word-count" pattern |
| 3 | Contacts per month + subscription | `05_may → yes/no` | Prefix the month number so a **text sort = calendar order** |
| 4 | Avg call duration per `poutcome` | `poutcome → duration` | Also min/max; why averages can't use a combiner |
| 5 | Age vs balance | `age band → balance` | Bucketing a continuous variable; median needs a buffer |

### Findings worth saying in the video

**Job 1: balance by job.** `retired` (2,319) and `housemaid` (2,084) have the highest average
balance; `blue-collar` (1,085), `unemployed` (1,089) and `services` (1,104) the lowest.

**Job 2: housing loans by education.** Secondary-educated clients are the most likely to have a housing loan
(1,430 yes vs 876 no = 62%). Tertiary is roughly 50/50 (663 vs 687).

**Job 3: the strongest business insight of this phase.**

| Month | Contacted | Success rate |
|---|---|---|
| **May** | **1,398** (31% of all calls) | **6.65%** ← lowest |
| Jul / Aug / Jun | 706 / 633 / 531 | 8.6% / 12.5% / 10.4% |
| **Mar / Sep / Oct / Dec** | only 49 / 52 / 80 / 20 | **42.9% / 32.7% / 46.3% / 45.0%** |

The bank calls the most when the success rate is *lowest*, and barely calls in
the months when nearly half the calls succeed. *(Caveat to mention: the small months have small
samples, so treat this as a hypothesis worth testing, not a proven fact.)*

**Job 4: call duration by previous outcome.** Clients whose previous campaign was a `success` get the
longest calls (339 s vs 254 s for `failure`). Engaged customers talk longer.

**Job 5: age vs balance.** Mean balance rises steadily with age: 1,058 (18–29) → 2,754 (60+).
The **median** is much lower than the mean in every band (e.g. 353 vs 1,058),
so balance is **heavily right-skewed**: a few rich clients pull the average up.
Only 1.1% of 60+ clients are overdrawn, versus about 8–10% of younger ones.

## 5. Reading the Hadoop job counters (what each number means)

```
Map input records=4522      ← 4521 clients + 1 header line
Map output records=4521     ← header skipped by the mapper ✓
Reduce input groups=12      ← 12 distinct job types reached the reducer
Reduce output records=12    ← one result line per group ✓
```
These counters let you **verify a job is correct without looking at the data**.
In the video, point at them.

## 6. Honest observation: Hadoop was *slower* here

| | Local pipe | Hadoop on YARN |
|---|---|---|
| All 5 jobs | < 1 second | **~213 seconds** |

Why? Every MapReduce job pays a fixed cost: ask YARN for containers, start
JVMs, write map output to disk, shuffle, write results to HDFS with replication.
For 367 KB that overhead is 99% of the time. MapReduce only wins when the data is
**far too big for one machine** (terabytes), where the parallelism outweighs the
overhead. This is the honest answer to *"is distributed always better?"*: **no.**
It's also exactly the motivation for **Spark** (Phase 3), which keeps data in memory
and avoids most of that disk I/O between steps.

## 7. How to run it yourself (and take screenshots)

```bash
cd "$PROJECT"
bash setup/start_services.sh
bash 01_hadoop_mapreduce/ingest_to_hdfs.sh                        # screenshot: ls + fsck
bash 01_hadoop_mapreduce/test_local.sh job3_contacts_by_month     # the Unix-pipe idea
bash 01_hadoop_mapreduce/run_job.sh   job3_contacts_by_month      # same thing, on YARN
bash 01_hadoop_mapreduce/run_all.sh                               # everything
```
While a job runs, open **http://localhost:8088** to see it in the YARN UI, and
**http://localhost:9870 → Utilities → Browse** to see `/data/bank/mapreduce/`.

## 8. Check yourself (likely interview questions)

1. **What happens between map and reduce?** Shuffle & sort: map output is
   partitioned by key, sent over the network and sorted, so each reducer gets all
   values for its keys together.
2. **Why is the map phase so easy to parallelise?** Each record is processed
   independently, with no shared state, so any number of mappers can run at once.
3. **What's a combiner, and could job 1 use one?** A mini-reducer that runs on each
   mapper's output to shrink network traffic. Not with averages directly, because the
   average of averages is wrong. You'd emit `(sum, count)` and divide at the end.
4. **What does Hadoop Streaming do?** It runs any executable as mapper/reducer, feeding records via
   stdin/stdout. That's why Python works on a Java framework.
5. **Why did Hadoop take 200 s for a 367 KB file?** Fixed per-job overhead (containers, JVM
   start-up, disk writes, shuffle). Distributed systems pay off only at large scale.
6. **Why is the output folder deleted before each run?** MapReduce refuses to overwrite an
   existing output directory, as a safety feature against destroying previous results.
