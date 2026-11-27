"""
Shared settings for the streaming apps: paths, schema, Spark session, and a
helper that runs queries until the producer has finished.

How the simulated stream works
------------------------------
producer.py drops CSV "chunk" files into LANDING one at a time, like a bank's
transaction system exporting a small batch every few seconds. Spark's file
source watches that folder: each new file becomes new rows of an unbounded
table. In production the source would be Kafka; the Spark code would be the
same apart from `.format("kafka")`.
"""
import os
import time

from pyspark.sql import SparkSession, types as T

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
STREAM_ROOT = os.path.join(os.path.expanduser("~"), "bigdata", "stream")
LANDING = os.path.join(STREAM_ROOT, "landing")          # where chunk files "arrive"
CHECKPOINTS = os.path.join(STREAM_ROOT, "checkpoints")  # streaming state and progress
DONE_MARKER = os.path.join(LANDING, "_DONE")            # '_' prefix: Spark ignores it
START_FILE = os.path.join(STREAM_ROOT, "stream_start.txt")
MODEL_PATH = "hdfs://localhost:9000/models/bank_subscription_model"   # saved in Part 3

BANK_COLUMNS = [
    ("age", T.IntegerType()), ("job", T.StringType()), ("marital", T.StringType()),
    ("education", T.StringType()), ("default", T.StringType()), ("balance", T.IntegerType()),
    ("housing", T.StringType()), ("loan", T.StringType()), ("contact", T.StringType()),
    ("day", T.IntegerType()), ("month", T.StringType()), ("duration", T.IntegerType()),
    ("campaign", T.IntegerType()), ("pdays", T.IntegerType()), ("previous", T.IntegerType()),
    ("poutcome", T.StringType()), ("y", T.StringType()),
]
# Every streamed record = the original 17 columns + 4 stream fields
STREAM_COLUMNS = [
    ("txn_id", T.StringType()),          # unique record id
    ("event_time", T.TimestampType()),   # when the transaction HAPPENED (not when it arrived)
    ("is_late", T.IntegerType()),        # 1 = producer delayed this record on purpose
    ("late_by_s", T.IntegerType()),      # how many seconds late it was delivered
] + BANK_COLUMNS
STREAM_SCHEMA = T.StructType([T.StructField(n, t) for n, t in STREAM_COLUMNS])


def spark_session(app_name):
    spark = (SparkSession.builder
             .master("local[*]")
             .appName(app_name)
             .config("spark.driver.memory", "1g")
             .config("spark.sql.shuffle.partitions", "4")     # state is kept per shuffle partition
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "ERROR"))
    return spark


def read_stream(spark):
    """An UNBOUNDED DataFrame: every CSV file that lands in LANDING adds rows to it.
    Streaming sources need an explicit schema (Spark can't infer from files that don't exist yet)."""
    return (spark.readStream
            .schema(STREAM_SCHEMA)
            .option("header", True)
            .csv("file://" + LANDING))


def checkpoint(name):
    """Where Spark records which files it has processed and its aggregation state,
    so a restarted query resumes exactly where it stopped (fault tolerance)."""
    return "file://" + os.path.join(CHECKPOINTS, name)


def announce_ready():
    print("READY: streaming queries started, waiting for data…", flush=True)


def run_until_producer_done(queries, timeout_s=900):
    """Keep the queries running until the producer drops its _DONE marker,
    then let every query finish the remaining files and stop cleanly."""
    start = time.time()
    while not os.path.exists(DONE_MARKER):
        if time.time() - start > timeout_s:
            print("Timeout waiting for producer", flush=True)
            break
        for q in queries:
            if q.exception():
                raise q.exception()
        time.sleep(1)
    for q in queries:
        q.processAllAvailable()     # drain everything that has arrived
    time.sleep(6)                    # one more trigger so console sinks print the final state
    for q in queries:
        save_progress(q)
        q.stop()


def save_progress(q):
    """Every micro-batch, Spark records metrics in query.recentProgress: rows in,
    rows/sec, and how long each phase took. Saved for the report, printed compactly."""
    import json
    os.makedirs(RESULTS, exist_ok=True)
    prog = [json.loads(p.json) if hasattr(p, "json") else p for p in q.recentProgress]
    with open(os.path.join(RESULTS, f"progress_{q.name}.json"), "w") as f:
        json.dump(prog, f, indent=1)
    print(f"\n--- Micro-batch metrics for query '{q.name}' ---", flush=True)
    print(f"{'batch':>5} {'rows':>6} {'total ms':>9} {'addBatch':>9} {'getBatch':>9} {'latestOffset':>12} {'walCommit':>9}")
    for p in prog:
        if p.get("numInputRows", 0) == 0:
            continue
        d = p.get("durationMs", {})
        print(f"{p['batchId']:>5} {p['numInputRows']:>6} {d.get('triggerExecution', 0):>9} {d.get('addBatch', 0):>9} "
              f"{d.get('getBatch', 0):>9} {d.get('latestOffset', 0):>12} {d.get('walCommit', 0):>9}", flush=True)


def stream_start():
    with open(START_FILE) as f:
        return float(f.read().strip())
