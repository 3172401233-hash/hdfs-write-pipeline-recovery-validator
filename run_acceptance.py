#!/usr/bin/env python3
"""Root convenience entry point for the strict acceptance report."""

from __future__ import annotations

import os
import sys

from hdfs_pipeline_recovery.acceptance import run_acceptance


def main() -> int:
    output = sys.argv[1] if len(sys.argv) > 1 else "artifacts/hdfs-acceptance-report.json"
    chaos_cases = int(os.environ.get("CHAOS_CASES", "24"))
    report = run_acceptance(output_path=output, chaos_cases=chaos_cases)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
