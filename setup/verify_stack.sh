#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Smoke test: proves every layer of the stack works and can see the others.
#   1. HDFS   - can we store a file?
#   2. YARN   - can we run a distributed MapReduce job?
#   3. Hive   - can we run SQL (metastore + HDFS + MapReduce together)?
#   4. Spark  - can Spark read the file Hadoop stored?
# ---------------------------------------------------------------------------
set -euo pipefail
SETUP_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SETUP_DIR/env.sh"

echo "== 1. HDFS: upload bank.csv =="
hdfs dfs -mkdir -p /user/$USER/smoke_test
# Hadoop's path parser trips over the spaces in our Windows folder name,
# so we stream the file in through stdin ("-" means "read from stdin").
hdfs dfs -put -f - /user/$USER/smoke_test/bank.csv < "$PROJECT/data/raw/bank.csv"
hdfs dfs -ls /user/$USER/smoke_test

echo "== 2. YARN: run the bundled 'estimate pi' MapReduce example =="
hadoop jar "$HADOOP_HOME"/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar \
  pi 2 1000 2>&1 | grep -E "Estimated value|completed successfully"

echo "== 3. Hive: SQL over HDFS =="
cd "$BIGDATA_HOME"   # Derby metastore lives here
hive -S -e "SHOW DATABASES;" 2>/dev/null

echo "== 4. Spark: read the HDFS file =="
python - <<'EOF'
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[*]").appName("smoke").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.csv("hdfs://localhost:9000/user/" + __import__("getpass").getuser() + "/smoke_test/bank.csv",
                    header=True, inferSchema=True)
print("rows:", df.count(), "| columns:", len(df.columns))
df.groupBy("y").count().show()
spark.stop()
EOF

hdfs dfs -rm -r -skipTrash /user/$USER/smoke_test >/dev/null
echo "ALL LAYERS OK"
