"""Strict acceptance runner for the HDFS pipeline recovery validator."""

from __future__ import annotations

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .bounded import BoundedMap, CapacityExceeded, MemoryLimits, ResourceBudget
from .errors import LeaseAlreadyHeld
from .naive import run_unsafe_canonical
from .performance import P99_RATIO_MAX, THROUGHPUT_RATIO_MIN, RECOVERY_BUDGET_MS, run_benchmark
from .scenario import run_canonical_scenario, run_chaos_case
from .models import Lease, PendingReplication, Pipeline


def _memory_bound_checks() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []

    def expect_capacity(name: str, operation):
        try:
            operation()
        except CapacityExceeded as exc:
            checks.append({
                "name": name,
                "passed": True,
                "code": exc.code,
                "details": exc.details,
            })
            return True
        checks.append({"name": name, "passed": False, "code": "CAPACITY_NOT_ENFORCED"})
        return False

    pipeline_map = BoundedMap("acceptance-pipelines", max_items=2, max_bytes=10 * 1024 * 1024)
    for index in range(2):
        pipeline_map.put(f"pipe-{index}", Pipeline(
            pipeline_id=f"pipe-{index}", block_id="blk-mem", generation_stamp=1001,
            epoch=index + 1, lease_id="lease-mem", lease_epoch=1, node_ids=["dn-1"]
        ))
    expect_capacity("pipeline-entry-hard-cap", lambda: pipeline_map.put(
        "pipe-overflow", Pipeline(
            pipeline_id="pipe-overflow", block_id="blk-mem", generation_stamp=1001,
            epoch=9, lease_id="lease-mem", lease_epoch=1, node_ids=["dn-1"]
        )
    ))
    pipeline_map.pop("pipe-0")
    pipeline_map.put("pipe-after-release", Pipeline(
        pipeline_id="pipe-after-release", block_id="blk-mem", generation_stamp=1002,
        epoch=10, lease_id="lease-mem", lease_epoch=2, node_ids=["dn-1"]
    ))
    checks.append({"name": "pipeline-cap-releases-and-reuses", "passed": len(pipeline_map) == 2})

    packet_budget = ResourceBudget("acceptance-packets", max_items=10, max_bytes=128)
    packet_budget.reserve(1, 80)
    expect_capacity("packet-byte-hard-cap", lambda: packet_budget.reserve(1, 60))
    packet_budget.release(1, 80)
    packet_budget.reserve(1, 100)
    checks.append({"name": "packet-budget-release", "passed": packet_budget.current_bytes == 100})

    lease_map = BoundedMap("acceptance-leases", max_items=2, max_bytes=10 * 1024 * 1024)
    for index in range(2):
        lease_map.put(f"lease-{index}", Lease(
            lease_id=f"lease-{index}", path=f"/file-{index}", client_id=f"client-{index}"
        ))
    expect_capacity("lease-entry-hard-cap", lambda: lease_map.put(
        "lease-overflow", Lease(lease_id="lease-overflow", path="/overflow", client_id="b")
    ))

    pending_map = BoundedMap("acceptance-pending-blocks", max_items=2, max_bytes=1024 * 1024)
    for index in range(2):
        pending_map.put(f"pending-{index}", PendingReplication(
            task_id=f"pending-{index}", block_id=f"blk-{index}", generation_stamp=1002,
            recovery_id=f"rec-{index}", target_length=4096, node_ids=["dn-1", "dn-2"]
        ))
    expect_capacity("pending-replication-entry-hard-cap", lambda: pending_map.put(
        "pending-overflow", PendingReplication(
            task_id="pending-overflow", block_id="blk-overflow", generation_stamp=1002,
            recovery_id="rec-overflow", target_length=4096, node_ids=["dn-1"]
        )
    ))

    limits = MemoryLimits(
        max_pipelines=4,
        max_packets=8,
        max_packet_bytes=4096,
        max_leases=4,
        max_lease_bytes=4096 * 1024,
        max_pending_replications=4,
        max_pending_replication_bytes=4 * 1024 * 1024,
        max_audit_events=16,
    )
    inventory = limits.build_inventory()
    for index in range(4):
        inventory.pipelines.put(f"cap-pipe-{index}", Pipeline(
            pipeline_id=f"cap-pipe-{index}", block_id="blk-cap", generation_stamp=1001,
            epoch=index + 1, lease_id="lease-cap", lease_epoch=1,
            node_ids=["dn-1", "dn-2", "dn-3"],
        ))
    expect_capacity("configured-pipeline-cap", lambda: inventory.pipelines.put(
        "cap-pipe-overflow", Pipeline(
            pipeline_id="cap-pipe-overflow", block_id="blk-cap", generation_stamp=1001,
            epoch=99, lease_id="lease-cap", lease_epoch=1, node_ids=["dn-1"]
        )
    ))

    from .models import Packet
    for index in range(3):
        inventory.packets.put(f"cap-packet-{index}", Packet(
            packet_id=f"cap-packet-{index}", seq=index, block_id="blk-cap",
            generation_stamp=1002, pipeline_id="cap-pipe-0", pipeline_epoch=1,
            lease_id="lease-cap", lease_epoch=1, offset=index * 1024,
            data=b"x" * 1024,
        ))
    expect_capacity("configured-packet-byte-cap", lambda: inventory.packets.put(
        "cap-packet-overflow", Packet(
            packet_id="cap-packet-overflow", seq=9, block_id="blk-cap",
            generation_stamp=1002, pipeline_id="cap-pipe-0", pipeline_epoch=1,
            lease_id="lease-cap", lease_epoch=1, offset=9000, data=b"y" * 1024,
        )
    ))

    for index in range(4):
        inventory.leases.put(f"cap-lease-{index}", Lease(
            lease_id=f"cap-lease-{index}", path=f"/cap-{index}", client_id=f"c-{index}"
        ))
    expect_capacity("configured-lease-cap", lambda: inventory.leases.put(
        "cap-lease-overflow", Lease(lease_id="cap-lease-overflow", path="/cap-over", client_id="x")
    ))

    for index in range(4):
        inventory.pending_blocks.put(f"cap-pending-{index}", PendingReplication(
            task_id=f"cap-pending-{index}", block_id=f"cap-blk-{index}",
            generation_stamp=1002, recovery_id=f"cap-rec-{index}", target_length=1024
        ))
    expect_capacity("configured-pending-block-cap", lambda: inventory.pending_blocks.put(
        "cap-pending-overflow", PendingReplication(
            task_id="cap-pending-overflow", block_id="cap-blk-over",
            generation_stamp=1002, recovery_id="cap-rec-over", target_length=1024
        )
    ))

    for index in range(100):
        inventory.events.append({"sequence": index})
    checks.append({
        "name": "audit-ring-bounded",
        "passed": len(inventory.events) == 16 and inventory.events.discarded == 84,
        "current": len(inventory.events),
        "max": 16,
        "discarded": inventory.events.discarded,
    })

    passed = all(check["passed"] for check in checks)
    return {
        "passed": passed,
        "checks": checks,
        "limits": limits.to_dict(),
        "inventory_stats": inventory.snapshots(),
    }


def _concurrency_check(thread_count: int = 8) -> Dict[str, Any]:
    from .cluster import HdfsCluster

    cluster = HdfsCluster()

    def write_one(index: int) -> bool:
        path = f"/concurrent/file-{index:02d}.dat"
        writer = cluster.create_writer(path, f"client-{index:02d}")
        cluster.create_pipeline(writer)
        chunks = [
            bytes(((index * 17 + seq * 31 + offset) & 0xFF) for offset in range(128))
            for seq in range(5)
        ]
        expected = b"".join(chunks)
        for seq, chunk in enumerate(chunks):
            writer.send_data(seq, chunk, offset=seq * 128)
        writer.close_write(len(expected))
        return cluster.read_path(path) == expected

    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        isolated_results = list(executor.map(write_one, range(thread_count)))

    shared_results = []

    def create_shared(index: int) -> str:
        try:
            cluster.create_writer("/concurrent/shared.dat", f"shared-client-{index}")
            return "created"
        except LeaseAlreadyHeld:
            return "rejected"

    with ThreadPoolExecutor(max_workers=4) as executor:
        shared_results = list(executor.map(create_shared, range(4)))

    issues = cluster.check_invariants()
    passed = (
        len(isolated_results) == thread_count
        and all(isolated_results)
        and shared_results.count("created") == 1
        and shared_results.count("rejected") == 3
        and not issues
    )
    return {
        "passed": passed,
        "thread_count": thread_count,
        "isolated_files_ok": isolated_results,
        "shared_open_results": shared_results,
        "invariant_issues": issues,
        "resource_stats": cluster.resource_stats(),
    }


def run_acceptance(
    output_path: Optional[str] = "artifacts/hdfs-acceptance-report.json",
    chaos_cases: int = 24,
    quick: bool = False,
) -> Dict[str, Any]:
    started = time.perf_counter()
    if quick:
        chaos_cases = min(chaos_cases, 8)
        benchmark = run_benchmark(wall_iterations=1_200, wall_payload_size=8_192, wall_rounds=1)
    else:
        benchmark = run_benchmark(wall_iterations=6_000, wall_payload_size=8_192, wall_rounds=3)

    canonical = run_canonical_scenario()
    chaos_results = []
    chaos_passed = 0
    max_recovery_ms = canonical.summary.get("recovery_duration_ms", 0.0) or 0.0
    for seed in range(1, chaos_cases + 1):
        result = run_chaos_case(seed)
        chaos_passed += int(result.ok)
        recovery_ms = result.summary.get("recovery_duration_ms", 0.0) or 0.0
        max_recovery_ms = max(max_recovery_ms, recovery_ms)
        chaos_results.append({
            "seed": seed,
            "ok": result.ok,
            "checks_passed": sum(check["passed"] for check in result.checks),
            "checks_total": len(result.checks),
            "recovery_duration_ms": round(recovery_ms, 3),
            "wall_ms": round(result.wall_ms, 3),
            "failed_checks": [
                {"name": check["name"], "code": check["code"], "message": check["message"]}
                for check in result.checks if not check["passed"]
            ],
        })

    negative = run_unsafe_canonical()
    memory = _memory_bound_checks()
    concurrency = _concurrency_check()
    recovery_slo_passed = max_recovery_ms <= RECOVERY_BUDGET_MS
    performance_passed = benchmark.passed

    checks = {
        "canonical_scenario": canonical.ok,
        "chaos_matrix": chaos_passed == chaos_cases,
        "negative_control_reproduced": negative.reproduced,
        "memory_hard_bounds": memory["passed"],
        "concurrency_isolation": concurrency["passed"],
        "recovery_slo": recovery_slo_passed,
        "throughput_and_p99_slo": performance_passed,
    }
    report = {
        "schema": "hdfs-pipeline-recovery-acceptance/v1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_ms": round((time.perf_counter() - started) * 1000.0, 3),
        "thresholds": {
            "recovery_budget_ms": RECOVERY_BUDGET_MS,
            "throughput_ratio_min": THROUGHPUT_RATIO_MIN,
            "p99_ratio_max": P99_RATIO_MAX,
        },
        "checks": checks,
        "passed": all(checks.values()),
        "canonical": canonical.to_report(),
        "chaos": {
            "cases": chaos_cases,
            "passed": chaos_passed,
            "max_recovery_duration_ms": round(max_recovery_ms, 3),
            "results": chaos_results,
        },
        "negative_control": negative.to_dict(),
        "memory_bounds": memory,
        "concurrency": concurrency,
        "performance": benchmark.to_dict(),
    }
    if output_path:
        os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
        with open(output_path, "w", encoding="utf-8") as handle:
            json.dump(report, handle, ensure_ascii=False, indent=2, sort_keys=False)
            handle.write("\n")
    return report
