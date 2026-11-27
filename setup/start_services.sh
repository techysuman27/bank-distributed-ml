#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Start the Hadoop daemons. Run this every time you open a fresh session
# (WSL stops everything when Ubuntu shuts down).
#
#   NameNode UI        -> http://localhost:9870   (browse HDFS files)
#   ResourceManager UI -> http://localhost:8088   (watch MapReduce jobs)
# ---------------------------------------------------------------------------
SETUP_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SETUP_DIR/env.sh"

running(){ jps | grep -qw "$1"; }

# setsid = start the daemon in its own session, detached from this terminal.
# Without it, closing the terminal sends SIGHUP ("hang up") and kills it.
running NameNode        || setsid hdfs --daemon start namenode
running DataNode        || setsid hdfs --daemon start datanode
running ResourceManager || setsid yarn --daemon start resourcemanager
running NodeManager     || setsid yarn --daemon start nodemanager

# The NameNode starts in read-only "safe mode" until DataNodes report in
hdfs dfsadmin -safemode wait >/dev/null

echo "Running Java processes:"
jps | grep -v Jps
