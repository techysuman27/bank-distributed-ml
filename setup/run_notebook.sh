#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Execute a Jupyter notebook top-to-bottom and save it WITH its outputs,
# so the submitted .ipynb shows every result without re-running.
#
# Usage: bash setup/run_notebook.sh 03_spark_eda/spark_eda.ipynb
# ---------------------------------------------------------------------------
set -euo pipefail
source "$(dirname "$0")/env.sh"
NB="$PROJECT/$1"

cd "$(dirname "$NB")"          # relative paths in the notebook resolve from here
jupyter nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.kernel_name=bank-spark \
  --ExecutePreprocessor.timeout=1200 \
  "$(basename "$NB")"
echo "Executed and saved: $1"
