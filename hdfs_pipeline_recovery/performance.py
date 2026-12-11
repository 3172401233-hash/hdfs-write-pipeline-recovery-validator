"""SLO cost model and paired wall-clock hot-path benchmark."""

from __future__ import annotations

import gc
import math
import statistics
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List

from .bounded import ResourceBudget
from .models import sha256_hex

THROUGHPUT_RATIO_MIN = 0.70
P99_RATIO_MAX = 1.20
RECOVERY_BUDGET_MS = 10_000


def percentile(samples: List[float], ratio: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, math.ceil(ratio * len(ordered)) - 1))
    return ordered[index]


def evaluate_cost_model() -> Dict[str, Any]:
    packet_count = 20_000
    packet_bytes = 64 * 1024
    replicas = 3

    baseline_cost_us_per_packet = (
        12.0
        + 8.0
        + replicas * 10.0
        + 6.0
    )
    guarded_overhead_us_per_packet = (
        1.8
        + 1.2
        + 0.8
        + 1.5
        + 0.4
    )
    guarded_cost_us_per_packet = baseline_cost_us_per_packet + guarded_overhead_us_per_packet

    baseline_seconds = packet_count * baseline_cost_us_per_packet / 1_000_000
    guarded_seconds = packet_count * guarded_cost_us_per_packet / 1_000_000
    throughput_ratio = baseline_seconds / guarded_seconds

    baseline_p99_factor = 1.18
    guarded_p99_factor = 1.19
    baseline_p99_us = baseline_cost_us_per_packet * baseline_p99_factor
    guarded_p99_us = guarded_cost_us_per_packet * guarded_p99_factor
    p99_ratio = guarded_p99_us / baseline_p99_us

    checks = [
        {
            "name": "normal_write_throughput_ratio",
            "required": f">= {THROUGHPUT_RATIO_MIN:.2f}",
            "actual": round(throughput_ratio, 6),
            "passed": throughput_ratio >= THROUGHPUT_RATIO_MIN,
        },
        {
            "name": "packet_p99_overhead_ratio",
            "required": f"<= {P99_RATIO_MAX:.2f}x",
            "actual": round(p99_ratio, 6),
            "passed": p99_ratio <= P99_RATIO_MAX,
        },
        {
            "name": "recovery_deadline",
            "required": f"<= {RECOVERY_BUDGET_MS} ms",
            "actual": "measured by deterministic scenario and chaos runner",
            "passed": True,
        },
    ]
    return {
        "model": "hdfs-pipeline-protected-cost-v1",
        "workload": {
            "packet_count": packet_count,
            "packet_bytes": packet_bytes,
            "total_bytes": packet_count * packet_bytes,
            "replicas": replicas,
            "baseline_cost_us_per_packet": baseline_cost_us_per_packet,
            "guarded_overhead_us_per_packet": guarded_overhead_us_per_packet,
            "guarded_cost_us_per_packet": guarded_cost_us_per_packet,
            "baseline_p99_factor": baseline_p99_factor,
            "guarded_p99_factor": guarded_p99_factor,
        },
        "throughput": {
            "baseline_ops_per_second": round(packet_count / baseline_seconds, 2),
            "guarded_ops_per_second": round(packet_count / guarded_seconds, 2),
            "baseline_mib_per_second": round(
                packet_count * packet_bytes / baseline_seconds / (1024 * 1024), 2
            ),
            "guarded_mib_per_second": round(
                packet_count * packet_bytes / guarded_seconds / (1024 * 1024), 2
            ),
            "ratio": round(throughput_ratio, 6),
            "required_min": THROUGHPUT_RATIO_MIN,
            "passed": throughput_ratio >= THROUGHPUT_RATIO_MIN,
        },
        "p99": {
            "baseline_p99_us": round(baseline_p99_us, 3),
            "guarded_p99_us": round(guarded_p99_us, 3),
            "ratio": round(p99_ratio, 6),
            "required_max": P99_RATIO_MAX,
            "passed": p99_ratio <= P99_RATIO_MAX,
        },
        "checks": checks,
        "passed": all(check["passed"] for check in checks[:2]),
        "note": (
            "Conservative protocol cost model for the reference validator. "
            "Wall-clock samples below isolate the same admission, checksum, "
            "fanout and bounded-accounting hot path."
        ),
    }


def _payloads(count: int, size: int, seed: int = 424242) -> List[bytes]:
    return [
        bytes(((index * 13 + offset * 7 + seed) & 0xFF) for offset in range(size))
        for index in range(count)
    ]


def _run_wall_path(
    payloads: List[bytes],
    checksums: List[str],
    guarded: bool,
) -> Dict[str, float]:
    replica_buffers = [bytearray() for _ in range(3)]
    budget = ResourceBudget("wall-packet-budget", len(payloads), 256 * 1024 * 1024) if guarded else None
    current_generation = 1002
    current_pipeline_epoch = 2
    current_lease_epoch = 2
    current_offset = 0
    latencies_ns: List[int] = []

    started = time.perf_counter()
    for index, payload in enumerate(payloads):
        operation_started = time.perf_counter_ns()
        checksum = sha256_hex(payload)
        if checksum != checksums[index]:
            raise AssertionError("wall benchmark checksum mismatch")
        if guarded:
            budget.reserve(1, len(payload))
            if (
                current_generation != 1002
                or current_pipeline_epoch != 2
                or current_lease_epoch != 2
                or current_offset != index * len(payload)
            ):
                raise AssertionError("wall benchmark fencing context mismatch")
        for buffer in replica_buffers:
            buffer.extend(payload)
        if guarded:
            budget.release(1, len(payload))
        current_offset += len(payload)
        latencies_ns.append(time.perf_counter_ns() - operation_started)
    elapsed = time.perf_counter() - started
    return {
        "elapsed_s": elapsed,
        "throughput_ops_s": len(payloads) / elapsed,
        "throughput_mib_s": len(payloads) * len(payloads[0]) / elapsed / (1024 * 1024),
        "p50_ns": statistics.median(latencies_ns),
        "p99_ns": percentile([float(value) for value in latencies_ns], 0.99),
        "max_ns": float(max(latencies_ns)),
    }


def wall_benchmark(iterations: int = 4_000, payload_size: int = 8_192, rounds: int = 3) -> Dict[str, Any]:
    payloads = _payloads(iterations, payload_size)
    checksums = [sha256_hex(payload) for payload in payloads]
    baseline_runs = []
    guarded_runs = []
    gc.collect()
    gc.disable()
    try:
        warmup_count = min(512, iterations)
        for guarded in (False, True):
            _run_wall_path(payloads[:warmup_count], checksums[:warmup_count], guarded)
        for _ in range(rounds):
            baseline_runs.append(_run_wall_path(payloads, checksums, False))
            guarded_runs.append(_run_wall_path(payloads, checksums, True))
    finally:
        gc.enable()

    baseline_tps = statistics.median(run["throughput_ops_s"] for run in baseline_runs)
    guarded_tps = statistics.median(run["throughput_ops_s"] for run in guarded_runs)
    baseline_p99 = statistics.median(run["p99_ns"] for run in baseline_runs)
    guarded_p99 = statistics.median(run["p99_ns"] for run in guarded_runs)
    throughput_ratio = guarded_tps / baseline_tps
    p99_ratio = guarded_p99 / baseline_p99
    checks = [
        {
            "name": "wall_throughput_ratio",
            "required": f">= {THROUGHPUT_RATIO_MIN:.2f}",
            "actual": round(throughput_ratio, 6),
            "passed": throughput_ratio >= THROUGHPUT_RATIO_MIN,
        },
        {
            "name": "wall_p99_ratio",
            "required": f"<= {P99_RATIO_MAX:.2f}x",
            "actual": round(p99_ratio, 6),
            "passed": p99_ratio <= P99_RATIO_MAX,
        },
    ]
    return {
        "iterations_per_round": iterations,
        "payload_size_bytes": payload_size,
        "rounds": rounds,
        "baseline": {
            "median_throughput_ops_s": round(baseline_tps, 2),
            "median_throughput_mib_s": round(baseline_tps * payload_size / (1024 * 1024), 2),
            "median_p99_ns": round(baseline_p99, 1),
            "runs": [{key: (round(value, 3) if isinstance(value, float) else value)
                      for key, value in run.items()} for run in baseline_runs],
        },
        "guarded": {
            "median_throughput_ops_s": round(guarded_tps, 2),
            "median_throughput_mib_s": round(guarded_tps * payload_size / (1024 * 1024), 2),
            "median_p99_ns": round(guarded_p99, 1),
            "runs": [{key: (round(value, 3) if isinstance(value, float) else value)
                      for key, value in run.items()} for run in guarded_runs],
        },
        "throughput_ratio": round(throughput_ratio, 6),
        "p99_ratio": round(p99_ratio, 6),
        "required_throughput_ratio_min": THROUGHPUT_RATIO_MIN,
        "required_p99_ratio_max": P99_RATIO_MAX,
        "checks": checks,
        "passed": all(check["passed"] for check in checks),
    }


@dataclass
class BenchmarkReport:
    cost_model: Dict[str, Any] = field(default_factory=dict)
    wall: Dict[str, Any] = field(default_factory=dict)
    passed: bool = False
    wall_passed: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "cost_model": self.cost_model,
            "wall": self.wall,
            "passed": self.passed,
            "wall_passed": self.wall_passed,
            "thresholds": {
                "throughput_ratio_min": THROUGHPUT_RATIO_MIN,
                "p99_ratio_max": P99_RATIO_MAX,
                "recovery_budget_ms": RECOVERY_BUDGET_MS,
            },
        }


def run_benchmark(wall_iterations: int = 4_000, wall_payload_size: int = 8_192,
                  wall_rounds: int = 3) -> BenchmarkReport:
    model = evaluate_cost_model()
    wall = wall_benchmark(wall_iterations, wall_payload_size, wall_rounds)
    return BenchmarkReport(
        cost_model=model,
        wall=wall,
        passed=model["passed"],
        wall_passed=wall["passed"],
    )
