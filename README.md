# 🏦 Financial Forecasting Frontier: Distributed ML on Banking Data

**Store → query → analyse → predict → act in real time.** An end-to-end distributed data system for a bank's marketing data, built on **Hadoop, Hive, Apache Spark, Spark ML and Spark Structured Streaming**.

![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-66CCFF?logo=apachehadoop&logoColor=black)
![Hive](https://img.shields.io/badge/Hive-3.1.3-FDEE21?logo=apachehive&logoColor=black)
![Spark](https://img.shields.io/badge/Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Platform](https://img.shields.io/badge/Ubuntu_24.04-WSL2-E95420?logo=ubuntu&logoColor=white)

> Capstone project, Module 2 (ML Engineering), Masters in Data Science, AlmaBetter.

---

## 📌 The problem

A bank calls thousands of customers to sell **term deposits**. Only **11.5%** say yes. With data arriving in volume and in real time, the bank needs to:

1. **Store and query** large customer data efficiently → *HDFS, MapReduce, Hive*
2. **Understand** what drives subscriptions → *Spark EDA*
3. **Predict** who is likely to subscribe → *Spark ML*
4. **React live** as new contacts happen → *Spark Structured Streaming*
5. **Scale** all of it efficiently → *data parallelism*

## 🏗️ Architecture

![System architecture](docs/images/architecture.svg)

**How the parts connect:**
- `bank.csv` is loaded **once** into HDFS, and every engine reads that same copy.
- **MapReduce and Hive** answer batch questions. Hive compiles SQL into the same MapReduce jobs written by hand in Part 1.
- **Spark EDA** finds the signals, and those findings decide the **ML features**.
- The trained model is saved as one **`PipelineModel`** (preprocessing + classifier) in HDFS. The **streaming app loads that exact object**, so live data is prepared identically (no training/serving skew).

## 🧰 Tech stack

| Layer | Technology | Role in this project |
|---|---|---|
| Storage | **HDFS** (Hadoop 3.3.6) | Distributed file system: raw data, Hive warehouse, saved model |
| Resources | **YARN** | Allocates CPU/RAM to MapReduce and Hive jobs |
| Batch | **MapReduce** (Hadoop Streaming + Python) | 5 hand-written map/reduce jobs |
| SQL | **Hive** 3.1.3 (Derby metastore) | `banking_data.client_info`, about 20 analytical queries |
| Analytics | **PySpark** 3.5.3 | DataFrames, UDFs, Spark SQL, window functions |
| ML | **Spark ML** | Pipeline, 4 classifiers, CrossValidator, feature importance |
| Real time | **Structured Streaming** | Aggregation, live scoring, event-time windows, watermarking |
| Monitoring | psutil, Spark REST API, Spark UI | CPU, memory, task and stage metrics |

Everything runs as a **single-node (pseudo-distributed) cluster** on Ubuntu 24.04 (WSL2). The daemons talk over network ports exactly as on a real cluster, so the code runs unchanged on many machines.

## 📁 Repository structure

```
bank-distributed-ml/
├── README.md
├── requirements.txt
├── data/
│   ├── raw/bank.csv                 # dataset (4,521 rows)
│   └── stream_chunks/               # 31 simulated stream files + manifest.json
├── setup/                           # reproducible environment
│   ├── 00_system_packages.sh        # Java 8, Python venv
│   ├── 01_install_hadoop.sh         # HDFS + YARN, single node
│   ├── 02_install_hive.sh           # Hive + Derby metastore
│   ├── 03_python_env.sh             # PySpark, Jupyter…
│   ├── start_services.sh / stop_services.sh
│   ├── verify_stack.sh              # smoke test of every layer
│   └── NOTES.md
├── 01_hadoop_mapreduce/             # Part 1a: HDFS ingestion + 5 MapReduce jobs
├── 02_hive/                         # Part 1b: 7 HiveQL files + results
├── 03_spark_eda/                    # Part 2: spark_eda.ipynb
├── 04_spark_ml/                     # Part 3: spark_ml.ipynb + metrics.json
├── 05_spark_streaming/              # Part 4: producer + 4 streaming apps + logs
├── 06_data_parallelism/             # Part 5: data_parallelism.ipynb
├── models/bank_subscription_model/  # trained Spark PipelineModel
└── docs/
    ├── images/                      # architecture + all charts
    ├── submission/                  # Word docs for Parts 1 & 4 (code + output per question), reflective summary
    └── reflective_summary.md
```
Every part folder has a **`NOTES.md`** explaining the concepts, results, problems hit and likely interview questions.

## 🔍 The five parts and their key results

### Part 1: Data management with Hadoop and Hive → [`01_hadoop_mapreduce/`](01_hadoop_mapreduce) · [`02_hive/`](02_hive)
- Ingested `bank.csv` into HDFS and wrote **5 MapReduce jobs in Python** (Hadoop Streaming), each tested first as a plain `cat | mapper | sort | reducer` pipe.
- Created the Hive database `banking_data` and table `client_info`, and answered every question in HiveQL (aggregations, `CORR`, `LAG` window functions, z-score anomaly detection).
- **Cross-checked:** MapReduce, Hive and Spark all produce the same numbers.

| Finding | Evidence |
|---|---|
| Previous success → current success | **64.3%** subscribe again vs 9.1% of never-contacted clients |
| The bank calls at the wrong time | May: 31% of calls, **6.7%** success. Mar/Sep/Oct/Dec: 33–46% |
| Balance is extremely skewed | Mean 1,423 vs median 444; one client at €71,188 (z = 18.8) |

### Part 2: Exploratory data analysis with Spark → [`03_spark_eda/`](03_spark_eda)

![Monthly contacts vs success](docs/images/eda_monthly_contacts_vs_success.png)

Explicit schema and `cache()`, a UDF compared with its built-in equivalent, Spark SQL temp views, and `explain()` showing the **partial aggregate → shuffle → final aggregate** plan. The findings are turned directly into modelling decisions (drop the leaky `duration`, use AUC-PR not accuracy, flag the `pdays=-1` sentinel…).

### Part 3: Predictive modelling with Spark ML → [`04_spark_ml/`](04_spark_ml)

| Model | AUC-PR (test) |
|---|---|
| **Random Forest** (tuned with CrossValidator) | **0.368** → 0.356 tuned |
| Logistic Regression | 0.348 |
| Gradient-Boosted Trees | 0.342 |
| Decision Tree | 0.301 |
| *Random baseline* | *0.116* |

<img src="docs/images/ml_gains_chart.png" width="48%" alt="Cumulative gains chart: top 20% of ranked clients reach 55% of subscribers"> <img src="docs/images/ml_feature_importance.png" width="48%" alt="Feature importance: poutcome, contact and month lead">

- **Business value:** calling the **top 20%** of model-ranked clients reaches **55% of all subscribers** (2.8× better than random).
- **Leakage lesson:** adding call `duration` "improves" AUC-PR to 0.53, but duration is only known *after* the call, so it's excluded from the deployable model.
- Accuracy is deliberately **not** used: a model that always says "no" scores 88.4%.

### Part 4: Real-time analysis with Spark Streaming → [`05_spark_streaming/`](05_spark_streaming)
A producer replays the campaign year as a live feed (1 month = 10 s, a file every 5 s, **4% of records delivered late**). Four streaming apps:

| App | What it shows |
|---|---|
| Live aggregation | Avg balance and duration per job, updated every 5 s; the final state equals the batch results |
| Live predictions | The Part 3 pipeline scores every incoming client; "call these first" list per batch |
| Event-time windows | 10 s / 1 min windows reveal bursts (May = 31% of traffic) and wealthier clients in quiet months |
| Watermark (20 s) | **All 94 records that were 10 s late were accepted**, 71 of 86 that were 40 s late were dropped, 0 on-time records lost. State: 3 windows vs 12 growing forever without a watermark |

![Streaming windows](docs/images/stream_windows_10s.png)

### Part 5: Data parallelism → [`06_data_parallelism/`](06_data_parallelism)

<img src="docs/images/par_partition_sizes.png" width="100%" alt="Rows per partition under round-robin, hash, range and coalesce partitioning">

- Compared round-robin, hash, range and coalesce partitioning. Hash-by-`job` **removes the shuffle** but leaves 2 of 8 partitions empty.
- Logistic Regression trained on 1–16 partitions: **same model quality every time, fastest at 2–4 partitions (≈ cores)**, slower beyond that from per-task overhead.
- Monitored CPU per core and memory: **memory (3.57 / 4.0 GB) was the real constraint**, not CPU.
- The FAIR scheduler gave short jobs a **2.6× faster response** while a long job ran.

## 🧗 Challenges solved along the way

| Problem | Root cause | Fix |
|---|---|---|
| Streaming batches stalled ~25 s | Windows clock 24 s fast; Ubuntu's time sync and WSL fought, so the clock **jumped every 10 s** | Disabled Ubuntu's time sync; diagnosed from Spark's batch metrics + backwards log timestamps |
| Hive queries failed ("return code 2") | `OutOfMemoryError`: the Hive CLI JVM defaults to 256 MB | `HADOOP_HEAPSIZE=1024` |
| Decision Tree AUC 0.465 (below random!) | `rawPrediction` holds leaf **counts** for trees | Evaluate on `probability` |
| Model "saved locally" was missing | Paths without a scheme go to the **default FS = HDFS** | Always write `hdfs://` or `file://` |
| Hadoop daemons died after commands | WSL sends `SIGHUP` when a session closes | Start them with `setsid` |
| Train/test class ratio drifted | `randomSplit` is approximate | Exact stratified split with a window function |

Full details are in each part's `NOTES.md` and in [`docs/reflective_summary.md`](docs/reflective_summary.md).

## ▶️ How to run

> Needs Windows with WSL2 (Ubuntu 24.04) or native Linux, about 4 GB RAM for Ubuntu, and about 2 GB of disk.

```bash
# 1. One-time setup (inside Ubuntu, from the project folder)
sudo bash setup/00_system_packages.sh
bash setup/download_binaries.sh
bash setup/01_install_hadoop.sh && bash setup/02_install_hive.sh && bash setup/03_python_env.sh
source ~/.bashrc

# 2. Every session
bash setup/start_services.sh          # HDFS + YARN
bash setup/verify_stack.sh            # optional smoke test

# 3. The five parts
bash 01_hadoop_mapreduce/ingest_to_hdfs.sh && bash 01_hadoop_mapreduce/run_all.sh
bash 02_hive/run_all.sh
bash setup/run_notebook.sh 03_spark_eda/spark_eda.ipynb
bash setup/run_notebook.sh 04_spark_ml/spark_ml.ipynb
bash 05_spark_streaming/run_all.sh
bash setup/run_notebook.sh 06_data_parallelism/data_parallelism.ipynb
```
The three notebooks also run in **Google Colab** unchanged: they detect Colab, install PySpark and download the data.

Web UIs while running: HDFS http://localhost:9870 · YARN http://localhost:8088 · Spark http://localhost:4040

## 🎓 What I learned
- **Distributed isn't automatically faster.** MapReduce took 213 s on a 367 KB file that a Unix pipe processes in under 1 s. Distribution pays off at scale, and overhead dominates below it.
- **One idea everywhere:** *partial aggregation → shuffle → combine* runs through MapReduce, Hive, Spark SQL, ML gradient sums and streaming state.
- **Measure, don't guess:** the hardest bugs (jumping clock, fake AUC, misplaced model) were found by reading metrics and logs, not by changing code at random.
- **Honest ML:** pick metrics for the business problem, keep the test set untouched, and refuse leaked features.

## 📄 Data
[UCI Bank Marketing dataset](https://archive.ics.uci.edu/dataset/222/bank+marketing) (Moro, Cortez & Rita, 2014), `bank.csv` 10% sample, licensed CC BY 4.0. The dataset has no year column, and its `loan`/`housing` fields are yes/no flags (no amounts). Both limitations are handled explicitly in Parts 1 and 5.
