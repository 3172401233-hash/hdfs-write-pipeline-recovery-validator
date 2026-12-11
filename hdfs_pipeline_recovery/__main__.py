"""Command line entry point for the HDFS pipeline recovery validator."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Dict, List, Optional

from .acceptance import run_acceptance
from .naive import run_unsafe_canonical
from .performance import run_benchmark
from .scenario import run_canonical_scenario, run_chaos_case


def _print_checks(checks: List[Dict[str, Any]]) -> None:
    for check in checks:
        marker = "PASS" if check.get("passed") else "FAIL"
        name = check.get("name", check.get("code", "check"))
        code = check.get("code", "")
        message = check.get("message", "")
        print(f"  [{marker}] {name}" + (f" ({code})" if code and code != "OK" else ""))
        if not check.get("passed") and message:
            print(f"         {message}")


def _cmd_demo(args: argparse.Namespace) -> int:
    canonical = run_canonical_scenario()
    negative = run_unsafe_canonical()
    if args.json:
        payload = {
            "canonical": canonical.to_report(),
            "negative_control": negative.to_dict(),
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False))
        return 0 if canonical.ok and negative.reproduced else 1
    print("HDFS write pipeline recovery canonical scenario")
    print(f"  canonical ok: {canonical.ok}")
    print(f"  checks: {sum(c['passed'] for c in canonical.checks)}/"
          f"{len(canonical.checks)} passed")
    print(f"  recovery duration: {canonical.summary.get('recovery_duration_ms')} ms")
    print(f"  stale packets rejected: "
          f"{canonical.summary.get('stale_packet_rejected')}")
    print(f"  stale acks rejected: "
          f"{canonical.summary.get('stale_ack_rejected')}")
    print(f"  old-generation reuse rejected: "
          f"{canonical.summary.get('old_generation_reuse_rejected')}")
    print(f"  negative control reproduced: {negative.reproduced}")
    print(f"  negative violation codes: {', '.join(negative.codes())}")
    if not canonical.ok or not negative.reproduced:
        _print_checks(canonical.checks)
        return 1
    print("DEMO_OK")
    return 0


def _cmd_acceptance(args: argparse.Namespace) -> int:
    report = run_acceptance(
        output_path=args.output,
        chaos_cases=args.chaos_cases,
        quick=args.quick,
    )
    print("HDFS pipeline recovery acceptance")
    for name, passed in report["checks"].items():
        print(f"  [{'PASS' if passed else 'FAIL'}] {name}")
    chaos = report["chaos"]
    print(f"  chaos: {chaos['passed']}/{chaos['cases']} seeds passed; "
          f"max recovery {chaos['max_recovery_duration_ms']} ms")
    perf = report["performance"]
    print(f"  cost-model throughput ratio: "
          f"{perf['cost_model']['throughput']['ratio']:.4f}")
    print(f"  cost-model P99 ratio: {perf['cost_model']['p99']['ratio']:.4f}")
    print(f"  wall throughput ratio: {perf['wall']['throughput_ratio']:.4f}")
    print(f"  wall P99 ratio: {perf['wall']['p99_ratio']:.4f}")
    if args.output:
        print(f"  report: {os.path.abspath(args.output)}")
    print("ACCEPTANCE_PASSED" if report["passed"] else "ACCEPTANCE_FAILED")
    return 0 if report["passed"] else 1


def _cmd_benchmark(args: argparse.Namespace) -> int:
    report = run_benchmark(
        wall_iterations=args.iterations,
        wall_payload_size=args.payload_size,
        wall_rounds=args.rounds,
    )
    payload = report.to_dict()
    if args.output:
        os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
    if args.json or not args.output:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(f"benchmark report written to {os.path.abspath(args.output)}")
        print(f"cost_model_passed={report.passed} wall_sample_passed={report.wall_passed}")
    return 0 if report.passed else 1


def _cmd_chaos(args: argparse.Namespace) -> int:
    failures = []
    for seed in range(1, args.cases + 1):
        result = run_chaos_case(seed)
        status = "PASS" if result.ok else "FAIL"
        print(f"[{status}] seed={seed} checks="
              f"{sum(c['passed'] for c in result.checks)}/{len(result.checks)} "
              f"recovery_ms={result.summary.get('recovery_duration_ms', 0):.1f}")
        if not result.ok:
            failures.append((seed, result))
            _print_checks([check for check in result.checks if not check["passed"]])
    if failures:
        print(f"CHAOS_FAILED: {len(failures)} seed(s)")
        return 1
    print(f"CHAOS_PASSED: {args.cases} seeds")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m hdfs_pipeline_recovery",
        description="Deterministic HDFS write-pipeline recovery validator",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo = sub.add_parser("demo", help="run canonical incident and negative control")
    demo.add_argument("--json", action="store_true", help="print JSON report")
    demo.set_defaults(func=_cmd_demo)

    acceptance = sub.add_parser("acceptance", help="run full strict acceptance")
    acceptance.add_argument("--output", default="artifacts/hdfs-acceptance-report.json")
    acceptance.add_argument("--chaos-cases", type=int, default=24)
    acceptance.add_argument("--quick", action="store_true")
    acceptance.set_defaults(func=_cmd_acceptance)

    benchmark = sub.add_parser("benchmark", help="run SLO model and wall benchmark")
    benchmark.add_argument("--iterations", type=int, default=4_000)
    benchmark.add_argument("--payload-size", type=int, default=8_192)
    benchmark.add_argument("--rounds", type=int, default=3)
    benchmark.add_argument("--output", default=None)
    benchmark.add_argument("--json", action="store_true")
    benchmark.set_defaults(func=_cmd_benchmark)

    chaos = sub.add_parser("chaos", help="run seeded chaos matrix")
    chaos.add_argument("--cases", type=int, default=24)
    chaos.set_defaults(func=_cmd_chaos)
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:  # noqa: BLE001 - CLI boundary reports stable failure
        print(f"ERROR: {getattr(exc, 'code', type(exc).__name__)}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
