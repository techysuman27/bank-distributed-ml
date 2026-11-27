#!/usr/bin/env bash
# Stop the Hadoop daemons cleanly (frees RAM when you're done for the day).
SETUP_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SETUP_DIR/env.sh"

yarn --daemon stop nodemanager
yarn --daemon stop resourcemanager
hdfs --daemon stop datanode
hdfs --daemon stop namenode
jps | grep -v Jps || echo "All Hadoop daemons stopped."
