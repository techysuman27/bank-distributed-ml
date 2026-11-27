#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Install Hive 3.1.3 on top of Hadoop.
#
# Hive itself stores NO data. It keeps two things:
#   1. Data files  -> in HDFS, under /user/hive/warehouse
#   2. Metadata    -> the "metastore": table names, columns, types, file
#                     locations. We use Derby, a tiny embedded database,
#                     which is fine for a single user. Production uses MySQL
#                     or PostgreSQL so many users can share it.
# When you run a query, Hive reads the metastore to find the files, then
# compiles your SQL into MapReduce jobs that run on YARN.
# ---------------------------------------------------------------------------
set -euo pipefail
SETUP_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SETUP_DIR/env.sh"

if [ ! -d "$HIVE_HOME" ]; then
  tar -xzf "$BIGDATA_HOME/downloads/apache-hive-3.1.3-bin.tar.gz" -C "$BIGDATA_HOME"
  mv "$BIGDATA_HOME/apache-hive-3.1.3-bin" "$HIVE_HOME"
  # Known incompatibility: Hive 3.1.3 ships an old Guava library that clashes
  # with Hadoop 3.3's newer one. Use Hadoop's version for both.
  rm -f "$HIVE_HOME"/lib/guava-*.jar
  cp "$HADOOP_HOME"/share/hadoop/common/lib/guava-*.jar "$HIVE_HOME/lib/"
  # Duplicate logging binding (only causes noisy warnings)
  rm -f "$HIVE_HOME"/lib/log4j-slf4j-impl-*.jar
fi

cat > "$HIVE_HOME/conf/hive-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:derby:;databaseName=$BIGDATA_HOME/metastore_db;create=true</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>/user/hive/warehouse</value></property>
  <property><name>hive.metastore.schema.verification</name><value>false</value></property>
  <!-- Small inputs (<128 MB) run as local MapReduce instead of a YARN job: much faster here -->
  <property><name>hive.exec.mode.local.auto</name><value>true</value></property>
  <!-- Print column headers in query results (nicer screenshots) -->
  <property><name>hive.cli.print.header</name><value>true</value></property>
  <property><name>hive.cli.print.current.db</name><value>true</value></property>
</configuration>
EOF

# Hive's CLI starts its JVM with only 256 MB by default. In local mode the
# whole MapReduce job runs INSIDE that JVM, and the map-side sort buffer alone
# is 100 MB, causing "OutOfMemoryError: Java heap space". Give it 1 GB.
cat > "$HIVE_HOME/conf/hive-env.sh" <<EOF
export HADOOP_HEAPSIZE=1024
export HADOOP_HOME=$HADOOP_HOME
export HIVE_CONF_DIR=$HIVE_HOME/conf
EOF

# Create the metastore tables inside Derby (once)
if [ ! -d "$BIGDATA_HOME/metastore_db" ]; then
  (cd "$BIGDATA_HOME" && schematool -dbType derby -initSchema)
fi

echo "Hive installed: $(hive --version 2>/dev/null | head -1)"
