#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN="${PYTHON:-python3}"
CHAOS_CASES="${CHAOS_CASES:-24}"

echo "== compileall =="
"$PYTHON_BIN" -m compileall -q hdfs_pipeline_recovery tests run_acceptance.py

echo "== unittest =="
"$PYTHON_BIN" -m unittest discover -s tests -p 'test_*.py' -v

echo "== canonical demo and negative control =="
"$PYTHON_BIN" -m hdfs_pipeline_recovery demo

echo "== strict acceptance (${CHAOS_CASES} chaos seeds) =="
CHAOS_CASES="$CHAOS_CASES" "$PYTHON_BIN" run_acceptance.py artifacts/hdfs-acceptance-report.json

echo "== SLO benchmark report =="
"$PYTHON_BIN" -m hdfs_pipeline_recovery benchmark \
  --output artifacts/benchmark-report.json

echo "ALL_CHECKS_PASSED"
