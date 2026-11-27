#!/usr/bin/env bash
# Download the Apache Hadoop and Hive release archives (~1 GB total, once).
# archive.apache.org keeps every old release forever; -C - resumes a broken
# download instead of starting over, --retry survives flaky connections.
set -euo pipefail
DL="$HOME/bigdata/downloads"
mkdir -p "$DL" && cd "$DL"

get() {   # get <url> <expected-min-size-MB>
  local f; f="$(basename "$1")"
  curl -fL --retry 10 --retry-delay 5 --retry-all-errors -C - -o "$f" "$1" || true
  local mb=$(( $(stat -c %s "$f") / 1024 / 1024 ))
  if [ "$mb" -lt "$2" ]; then echo "FAILED: $f is only ${mb} MB"; exit 1; fi
  echo "OK: $f (${mb} MB)"
}

get https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz 600
get https://archive.apache.org/dist/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz 250
