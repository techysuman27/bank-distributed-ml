#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Python virtual environment for Spark work.
#
# "pip install pyspark" ships a full Spark 3.5 distribution (spark-submit,
# the JVM jars, everything). Spark runs in "local[*]" mode here: one JVM
# with one worker thread per CPU core, which is the same programming model
# as a cluster, just with threads instead of machines.
# ---------------------------------------------------------------------------
set -euo pipefail
SETUP_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SETUP_DIR/env.sh"

[ -d "$VENV" ] || python3 -m venv "$VENV"
"$VENV/bin/pip" install --upgrade pip -q
"$VENV/bin/pip" install -q -r "$SETUP_DIR/../requirements.txt"
"$VENV/bin/python" -m ipykernel install --user --name bank-spark --display-name "Python (bank-spark)"

echo "PySpark: $("$VENV/bin/python" -c 'import pyspark; print(pyspark.__version__)')"
