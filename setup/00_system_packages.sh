#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Step 0 of setup: OS-level packages (needs sudo, run once).
#
#   Java 8   -> Hadoop, Hive and Spark are JVM programs. Hive 3.1 is only
#               fully compatible with Java 8, so we standardise on it.
#   venv/pip -> an isolated Python environment for PySpark + Jupyter.
#
# Run from Windows:
#   wsl -d Ubuntu -- sudo bash setup/00_system_packages.sh
# ---------------------------------------------------------------------------
set -euo pipefail

apt-get update -y
apt-get install -y openjdk-8-jdk-headless python3-venv python3-pip wget curl

echo
echo "Java installed at: $(dirname "$(dirname "$(readlink -f "$(which java)")")")"
java -version
echo "System packages done."
