#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Install Hadoop 3.3.6 as a SINGLE-NODE ("pseudo-distributed") cluster.
#
# A real cluster has many machines. Here every daemon runs on one machine,
# but they talk to each other over the network exactly as they would on a
# cluster, so the code we write would run unchanged on a 100-node cluster.
#
#   HDFS daemons : NameNode (the "index": which file is in which block where)
#                  DataNode (stores the actual blocks)
#   YARN daemons : ResourceManager (hands out CPU/RAM to jobs)
#                  NodeManager     (runs the job's containers on this machine)
# ---------------------------------------------------------------------------
set -euo pipefail
SETUP_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SETUP_DIR/env.sh"

mkdir -p "$BIGDATA_HOME"
if [ ! -d "$HADOOP_HOME" ]; then
  tar -xzf "$BIGDATA_HOME/downloads/hadoop-3.3.6.tar.gz" -C "$BIGDATA_HOME"
  mv "$BIGDATA_HOME/hadoop-3.3.6" "$HADOOP_HOME"
fi
mkdir -p "$BIGDATA_HOME/hdfs/namenode" "$BIGDATA_HOME/hdfs/datanode" "$BIGDATA_HOME/tmp"

# Hadoop's own scripts need JAVA_HOME set explicitly
grep -q "^export JAVA_HOME=" "$HADOOP_CONF_DIR/hadoop-env.sh" || \
  echo "export JAVA_HOME=$JAVA_HOME" >> "$HADOOP_CONF_DIR/hadoop-env.sh"

# core-site.xml: WHERE is the file system? -> hdfs://localhost:9000
cat > "$HADOOP_CONF_DIR/core-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>$BIGDATA_HOME/tmp</value></property>
</configuration>
EOF

# hdfs-site.xml: HOW is data stored? replication=1 because we have 1 DataNode
# (a real cluster uses 3 copies of every block so a dead machine loses nothing)
cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$BIGDATA_HOME/hdfs/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$BIGDATA_HOME/hdfs/datanode</value></property>
</configuration>
EOF

# mapred-site.xml: run MapReduce jobs on YARN, with small containers (our RAM is limited)
cat > "$HADOOP_CONF_DIR/mapred-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
  <property><name>yarn.app.mapreduce.am.env</name><value>HADOOP_MAPRED_HOME=$HADOOP_HOME</value></property>
  <property><name>mapreduce.map.env</name><value>HADOOP_MAPRED_HOME=$HADOOP_HOME</value></property>
  <property><name>mapreduce.reduce.env</name><value>HADOOP_MAPRED_HOME=$HADOOP_HOME</value></property>
  <property><name>yarn.app.mapreduce.am.resource.mb</name><value>512</value></property>
  <property><name>yarn.app.mapreduce.am.command-opts</name><value>-Xmx400m</value></property>
  <property><name>mapreduce.map.memory.mb</name><value>512</value></property>
  <property><name>mapreduce.map.java.opts</name><value>-Xmx400m</value></property>
  <property><name>mapreduce.reduce.memory.mb</name><value>512</value></property>
  <property><name>mapreduce.reduce.java.opts</name><value>-Xmx400m</value></property>
</configuration>
EOF

# yarn-site.xml: how much of this machine YARN may hand out (2 GB, 2 cores)
cat > "$HADOOP_CONF_DIR/yarn-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>
  <property><name>yarn.nodemanager.resource.memory-mb</name><value>2048</value></property>
  <property><name>yarn.nodemanager.resource.cpu-vcores</name><value>2</value></property>
  <property><name>yarn.scheduler.minimum-allocation-mb</name><value>256</value></property>
  <property><name>yarn.scheduler.maximum-allocation-mb</name><value>2048</value></property>
  <property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>
  <property><name>yarn.nodemanager.env-whitelist</name>
    <value>JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_HOME,PATH,LANG,TZ,HADOOP_MAPRED_HOME</value></property>
</configuration>
EOF

# Format the NameNode ONCE: creates an empty file-system index (like formatting a disk)
if [ ! -d "$BIGDATA_HOME/hdfs/namenode/current" ]; then
  hdfs namenode -format -nonInteractive
fi

# Make every new Ubuntu terminal load env.sh
grep -q "bigdata env" "$HOME/.bashrc" || \
  echo "source \"$SETUP_DIR/env.sh\"  # bigdata env" >> "$HOME/.bashrc"

echo "Hadoop installed: $(hadoop version | head -1)"
