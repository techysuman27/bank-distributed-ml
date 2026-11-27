# Phase 0 — Setting up the distributed platform

> **One-line summary for the video:** "I built a single-node Hadoop cluster with
> HDFS for storage, YARN for resource management, Hive as the SQL layer and
> Spark for in-memory processing, all running in Ubuntu on WSL2."

---

## 1. What we installed and why

| Layer | Tool | Version | Job in one sentence |
|---|---|---|---|
| Runtime | **Java (OpenJDK)** | 8 | Hadoop, Hive and Spark are all Java/Scala programs, so they need a JVM. Java 8 because Hive 3.1 is only fully compatible with it. |
| Storage | **HDFS** | Hadoop 3.3.6 | Splits big files into 128 MB **blocks** and spreads them across machines. |
| Resources | **YARN** | Hadoop 3.3.6 | The cluster's "operating system": decides which job gets how much CPU and RAM. |
| Batch engine | **MapReduce** | Hadoop 3.3.6 | The original way to process HDFS data: *map* (transform each row) → *shuffle* (group by key) → *reduce* (aggregate). |
| SQL layer | **Hive** | 3.1.3 | Lets you write SQL. It translates the SQL into MapReduce jobs for you. |
| Fast engine | **Spark (PySpark)** | 3.5.3 | Processes data **in memory** (RAM) instead of writing to disk between steps, which makes it 10–100× faster than MapReduce. |
| Workbench | Python venv + Jupyter | 3.12 | Isolated Python with pandas, matplotlib and psutil for notebooks. |

## 2. How the pieces talk to each other

```
 Windows (you edit code here)                Ubuntu on WSL2 (everything runs here)
 ┌──────────────────────────┐   /mnt/c/...   ┌─────────────────────────────────────────────┐
 │ bank-distributed-ml/     │ ─────────────► │  HDFS  hdfs://localhost:9000                │
 │   data/raw/bank.csv      │                │   ├─ NameNode :9870  (the index / metadata) │
 │   01_…/ 02_…/ scripts    │                │   └─ DataNode        (the actual blocks)    │
 └──────────────────────────┘                │                                             │
                                             │  YARN                                       │
                                             │   ├─ ResourceManager :8088 (the boss)       │
                                             │   └─ NodeManager    (runs job containers)   │
                                             │                                             │
                                             │  Hive ── metastore (Derby DB: table schema) │
                                             │     └── compiles SQL ──► MapReduce on YARN  │
                                             │                                             │
                                             │  Spark local[*] ── reads/writes HDFS        │
                                             └─────────────────────────────────────────────┘
```

**Key idea, "pseudo-distributed":** every daemon runs on one PC, but they still
talk to each other over network ports (9000, 9870, 8088…), exactly as on a real
cluster. So the code we write would run unchanged on a 100-machine cluster.
Only the config would change (more DataNodes, `dfs.replication=3`).

## 3. Key config decisions (good for interview questions)

| Setting | Value | Why |
|---|---|---|
| `fs.defaultFS` | `hdfs://localhost:9000` | Paths like `/user/dataw/x` now mean HDFS, not the local disk. |
| `dfs.replication` | `1` | We have one DataNode. Production uses **3** copies for fault tolerance. |
| YARN memory | 2 GB, 2 vcores | The laptop has ~3.7 GB for Ubuntu. Leave room for Spark and the OS. |
| Container size | 512 MB | Small containers mean more of them fit, so there's more parallelism. |
| Hive metastore | Derby (embedded) | Fine for one user. Production uses MySQL/PostgreSQL so many users share one catalog. |
| `hive.exec.mode.local.auto` | `true` | Small queries skip YARN scheduling overhead and run in local mode. |

## 4. Your daily workflow

Open the **Ubuntu** terminal (or `wsl` from PowerShell), then:

```bash
cd "$PROJECT"
bash setup/start_services.sh   # start NameNode, DataNode, ResourceManager, NodeManager
jps                            # list running Java daemons (should show all 4)
# ... do your work ...
bash setup/stop_services.sh    # free the RAM when done
```

Web UIs (open in your Windows browser while the services run):
- HDFS file browser → http://localhost:9870 → *Utilities → Browse the file system*
- YARN jobs → http://localhost:8088
- Spark job UI → http://localhost:4040 (only while a Spark job is running)

These UIs make great video screenshots, because they prove the work ran on a distributed system.

## 5. Problems we hit and how we solved them
*(Raw material for the reflective summary and the "Challenges" part of the video.)*

| Problem | Root cause | Fix |
|---|---|---|
| Apache download failed | `dlcdn.apache.org` only hosts the newest releases | Use `archive.apache.org`, plus `curl` with retry and resume |
| Hadoop daemons died after the command finished | WSL sends `SIGHUP` to processes when a session closes | Start daemons with `setsid` (their own detached session) |
| `hdfs dfs -put` said "No such file" | Hadoop's path parser breaks on spaces (`Almabetter Project/Mod 2`) | Stream via stdin: `hdfs dfs -put - /dest < file` |
| Hive/Hadoop library clash (prevented in advance) | Hive 3.1.3 ships old Guava 19, Hadoop 3.3 uses Guava 27 | Replace Hive's Guava jar with Hadoop's |
| Limited RAM (7.7 GB laptop) | Docker multi-container clusters need 6–8 GB | Native single-node install in WSL with small YARN containers |
| Streaming batches stalled about 25 s (found in Phase 5) | Windows clock 24 s fast vs internet time; Ubuntu's `systemd-timesyncd` and WSL's host sync fought, making the clock jump every 10 s | `sudo systemctl disable --now systemd-timesyncd` so WSL follows Windows consistently (undo with `enable --now`) |

## 6. Smoke test result (`setup/verify_stack.sh`)

```
1. HDFS  : bank.csv stored (375,542 bytes)            ✅
2. YARN  : MapReduce "estimate pi" job → 3.144        ✅
3. Hive  : SHOW DATABASES → default                   ✅
4. Spark : read from HDFS → 4521 rows, 17 columns     ✅
           y = no: 4000 | yes: 521   (only 11.5% subscribed → imbalanced!)
```

The 11.5% figure matters later: a model that always says "no" would already
be **88.5% accurate**. That's why accuracy alone is a misleading metric for this
project. Remember it for Phase 5.

## 7. Check yourself (likely interview questions)
1. *What's the difference between the NameNode and a DataNode?*
   The NameNode holds metadata (which blocks make up which file, and where they are). DataNodes hold the actual bytes.
2. *Why does HDFS replicate blocks?* Commodity machines fail. With 3 copies, one dead disk loses no data.
3. *What does YARN do that HDFS doesn't?* HDFS stores data. YARN allocates compute (CPU and RAM) to jobs that process it.
4. *Where does Hive keep the data, and where does it keep the table definition?*
   Data is in HDFS (`/user/hive/warehouse`). The definition is in the metastore database.
5. *Why is Spark faster than MapReduce?* MapReduce writes intermediate results to disk after every step. Spark keeps them in memory and optimises the whole chain of steps (the DAG) before running it.
