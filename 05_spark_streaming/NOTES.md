# Phase 5 — Real-time analysis with Spark Structured Streaming

> **One-line summary for the video:** "I simulated a live feed of bank transactions
> and built four Spark Structured Streaming apps: live aggregates per job, live
> predictions with the saved ML pipeline, event-time window trends, and watermarking
> to handle late, out-of-order data with bounded memory."

---

## 1. Where this phase sits

```
 bank.csv ─► producer.py ─► chunk files every 5 s ─► ~/bigdata/stream/landing/
                (event_time, 4% late, shuffled)               │  Spark file source (readStream)
                                                              ▼
           ┌──────────────────────┬─────────────────────┬───────────────────────┬─────────────────────┐
           │ 1 aggregate by job   │ 2 predict (model    │ 3 windows 10 s / 1 min │ 4 watermark 20 s    │
           │   complete mode      │   from HDFS, Ph. 4) │   event-time trends    │   late-data handling│
           └──────────────────────┴─────────────────────┴───────────────────────┴─────────────────────┘
```
**The key mental model:** Structured Streaming treats a stream as an **unbounded table**
that keeps growing. You write a normal DataFrame query, and Spark runs it **incrementally**:
every trigger (5 s) it processes only the *new* rows and merges them into stored **state**.
In production the source would be **Kafka**; only the `readStream.format(...)` line would change.

## 2. Files

| File | Role |
|---|---|
| `producer.py` | Turns bank.csv into 31 chunk files (saved in `data/stream_chunks/` + `manifest.json`) and replays them into the landing folder every 5 s |
| `common.py` | Shared schema, paths, Spark session, the "run until producer done" helper, micro-batch metrics |
| `stream_1_aggregate.py` | **Q1:** live average balance and duration per job |
| `stream_2_predict.py` | **Q2:** loads the Phase 4 pipeline from HDFS and scores every transaction |
| `stream_3_windows.py` | **Q3:** 10 s and 1 min event-time windows, plus trend analysis and chart |
| `stream_4_watermark.py` | **Q4:** same windows with vs without a 20 s watermark |
| `run_demo.sh <app>` / `run_all.sh` | Start an app, wait for READY, run the producer, collect logs |
| `results/` | Full logs of every run, final CSVs, per-batch Spark metrics (`progress_*.json`) |

## 3. How the simulation works (so you can explain it)

- **Time compression:** the 12-month campaign is replayed in about 2 minutes. **1 calendar month = 10 s** of event time, and a
  chunk file arrives every 5 s, so May's 1,398 calls arrive as a visible burst.
- **Event time vs processing time:** each record carries `event_time` (when the transaction
  *happened*). Spark receives it later (*processing time*). Windows and watermarks use event time.
- **Late and out-of-order data:** 180 records (4%) are delivered late: **94 by 10 s, 86 by 40 s**.
  Every chunk is also shuffled. Each late record is tagged (`is_late`, `late_by_s`), so the
  watermark's behaviour can be *verified*, not just claimed.
- **Atomic delivery:** files are written under a hidden temp name and then renamed, so Spark never reads half a file.

## 4. Results, question by question

### Q1: Real-time aggregation by job (`complete` output mode)
- 30 micro-batches, each re-printing the updated table (management, blue-collar…) as data arrives.
- Final state: 4,521 transactions. Management avg balance 1,766.93, retired 2,319.19,
  **identical to the batch results in Phases 1–3**. Same answer, computed incrementally.
- Spark stored only a few numbers per job (count, sums) as **state**, never the raw rows.

### Q2: Real-time predictions (`append` mode + `foreachBatch`)
- `PipelineModel.load("hdfs://…/models/bank_subscription_model")`, then `model.transform(stream)`.
  The **same object** that was evaluated in Phase 4 now scores live data, with identical caps and encodings.
- Every batch prints the 5 clients most worth calling right now. All 4,521 were scored, and 1,265 (28%) were flagged as likely subscribers.
- Among flagged clients, 26.2% actually subscribed vs an 11.5% base rate. **Caveat:** the brief asks us to stream
  bank.csv, which the model was trained on, so this number is illustrative only. The honest estimate is Phase 4's held-out test set.

### Q3: Window operations and trends
| 10 s window (= month) | Transactions | Avg balance | Success % |
|---|---|---|---|
| may | **1,398** | 1,104 | **6.7** |
| jul / aug | 706 / 633 | 789 / 1,455 | 8.6 / 12.5 |
| mar / sep / oct / dec | 49 / 52 / 80 / 20 | 2,050 / 1,589 / **2,739** / **3,567** | **42.9 / 32.7 / 46.3 / 45.0** |

1-minute windows: 148 → **3,199** → 1,174 transactions (the middle minute holds Feb–Jul).

**Trend analysis (the written analysis the brief asks for):**
1. **Volume is extremely bursty.** One 10 s window (May) holds 31% of all traffic. A real-time
   system must be sized for peaks, not averages, which is a classic streaming design concern.
2. **Volume and conversion move in opposite directions.** The busiest windows have the lowest
   success rates, and the quietest windows convert 33–46%.
3. **New pattern visible in the windows:** quiet windows also have **much higher average balances**
   (Oct 2,739, Dec 3,567 vs Jul 789). Off-peak calls seem to target wealthier clients, which is
   a likely contributor to their high conversion. *Anomaly to flag:* Dec is only 20 records, so
   its average is driven by a handful of clients.
4. **Late data landed correctly:** all 180 late records were counted in the window of their
   *event* time (e.g. 70 late records in May's window), not the window in which they arrived.

### Q4: Watermarking (late and out-of-order data)
`withWatermark("event_time", "20 seconds")` means watermark = (max event time seen) − 20 s.

| | Without watermark | With 20 s watermark |
|---|---|---|
| Records counted | 4,521 (all) | 4,450 |
| 10 s-late records (94) | accepted | **94 / 94 accepted** |
| 40 s-late records (86) | accepted | **71 dropped**, 15 accepted |
| On-time records dropped | 0 | **0** |
| Windows kept in memory at the end | **12, and growing forever** | **3** (peak 4) |

**How it improves real-time analytics:**
- **Correctness for reasonable lateness:** anything up to 20 s late is guaranteed to be counted in the right window.
- **Bounded memory:** once the watermark passes a window's end, the window is *final*. Spark
  emits it and deletes its state. Without a watermark the state grows forever, and a 24/7
  stream would eventually run out of memory.
- **The trade-off:** lateness allowance vs completeness vs latency. A bigger allowance accepts more late data
  but keeps windows open (and memory used) longer, and final results come out later.

**Two subtleties found by measuring:**
1. *Why were 15 of the 40 s-late records accepted?* Spark only guarantees that records within the
   threshold are kept. Records beyond it "may or may not" be dropped, because Spark drops a record
   only if its **window** has already closed. At the end of the stream no newer data arrives, the watermark stops
   advancing, and those windows stay open.
2. *Why does Spark's `numRowsDroppedByWatermark` metric say 14, not 71?* Spark **pre-aggregates**
   rows per partition and window before the stateful step, so the metric counts pre-aggregated rows.
   The true record count is 4,521 − 4,450 = **71**.

## 5. Output modes, triggers, checkpoints (interview vocabulary)

| Concept | Used in | Meaning |
|---|---|---|
| `complete` mode | Q1, Q3 | Re-emit the **whole** result table each batch |
| `append` mode | Q2 | Emit each row **once**, when final. Right for stateless scoring |
| `update` mode | Q4 | Emit only the rows (windows) that **changed** this batch |
| `trigger(processingTime="5 seconds")` | all | Start a micro-batch every 5 s if new data exists |
| `checkpointLocation` | all | Records processed files and state, so a restarted query resumes exactly where it stopped (**fault tolerance**, exactly-once) |
| `foreachBatch` | Q2–Q4 | Each micro-batch handed over as a normal DataFrame, for custom sinks (DB writes, alerts) |
| `query.recentProgress` | all | Per-batch metrics: rows, durations, watermark, state size (saved in `results/progress_*.json`) |

## 6. The challenge worth telling in the video: the jumping clock

**Symptom:** batches arrived in bursts about 25 s apart instead of every 5 s (11 batches for 31 files).

**Investigation, step by step (measure, don't guess):**
1. Spark's per-batch metrics showed processing took < 2 s, so Spark itself wasn't slow.
2. The producer log showed files arriving on time, every 5 s.
3. Spark's INFO log had **timestamps going backwards** (07:32:33 → 07:32:09).
4. A clock test showed the Ubuntu clock **jumping +24 s every 10 s** and snapping back.
5. Root cause: the **Windows clock was 24.3 s fast** (never synced to internet time). Ubuntu's time service
   kept correcting to internet time, and WSL kept resetting it to Windows' time.

**Fix:** disabled Ubuntu's `systemd-timesyncd`, so WSL now follows the Windows clock consistently.
Result: 30 batches about 4.6 s apart. (To undo: `sudo systemctl enable --now systemd-timesyncd`. Better
still, turn on "Set time automatically" in Windows.)

**Why it mattered beyond speed:** triggers, windows and watermarks are all *time-based*. A clock
that jumps would silently corrupt exactly the results Q3 and Q4 are about.

## 7. How to run (and screenshot)

```bash
cd "$PROJECT"
bash setup/start_services.sh
bash 05_spark_streaming/run_demo.sh stream_1_aggregate     # ≈ 3.5 min each
bash 05_spark_streaming/run_demo.sh stream_2_predict
bash 05_spark_streaming/run_demo.sh stream_3_windows
bash 05_spark_streaming/run_demo.sh stream_4_watermark
```
**For a live demo in the video:** open two Ubuntu terminals. In one run `python stream_1_aggregate.py`
(from `05_spark_streaming/`), and in the other run `python producer.py` once it prints READY. The table updates
on screen every 5 s. Open http://localhost:4040 → *Structured Streaming* tab for live charts of input rate and batch duration.

## 8. Check yourself (likely interview questions)

1. **What is Spark Streaming's role in banking?** Fraud detection (score each transaction within seconds),
   live dashboards, alerts (unusual balance drops), and real-time next-best-offer, like our live "call these clients first" list.
2. **Micro-batch vs record-at-a-time?** Structured Streaming collects new data each trigger into a small batch.
   Latency is seconds, and in exchange you get batch-engine throughput, exactly-once guarantees and the same API as batch.
3. **Event time vs processing time?** When it happened vs when Spark saw it. Windows on event time give correct
   results even when data arrives late or out of order.
4. **What does a watermark do, and what's the trade-off?** It bounds how late data may be (and so how long state is kept).
   A longer watermark is more complete but uses more memory and gives later final results.
5. **Why is the checkpoint important?** It enables restart without data loss or double counting, because the offsets and state are persisted.
6. **Why `append` mode for predictions but `complete`/`update` for aggregations?** A scored row never changes. An aggregate changes as more rows arrive.
7. **How would you take this to production?** Use a Kafka source, write to a database or alert topic via `foreachBatch`,
   keep checkpoints on HDFS/S3, run on a cluster (YARN/Kubernetes), monitor `recentProgress`, and use the RocksDB state store for large state.
