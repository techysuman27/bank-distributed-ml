# ---------------------------------------------------------------------------
# Environment variables for the whole big-data stack.
# Sourced from ~/.bashrc so every Ubuntu terminal knows where things live.
# ---------------------------------------------------------------------------
export BIGDATA_HOME="$HOME/bigdata"

# Java: the runtime every component (Hadoop, Hive, Spark) runs on
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64

# Hadoop: HDFS (storage) + YARN (resource manager) + MapReduce (batch engine)
export HADOOP_HOME="$BIGDATA_HOME/hadoop"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export HADOOP_MAPRED_HOME="$HADOOP_HOME"

# Hive: SQL layer that turns HiveQL into jobs over files in HDFS
export HIVE_HOME="$BIGDATA_HOME/hive"

# Python virtual environment holding PySpark, Jupyter, pandas...
export VENV="$BIGDATA_HOME/venv"
export PYSPARK_PYTHON="$VENV/bin/python"
# Bind Spark to localhost (silences "hostname resolves to a loopback address" warnings)
export SPARK_LOCAL_IP=127.0.0.1

# Project folder = the parent of this setup/ folder, wherever the repo was cloned
export PROJECT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export PATH="$VENV/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HIVE_HOME/bin:$JAVA_HOME/bin:$PATH"
