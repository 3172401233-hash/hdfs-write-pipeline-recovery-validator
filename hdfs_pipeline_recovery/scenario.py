"""Deterministic canonical incident and seeded chaos scenarios."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .cluster import HdfsCluster, PacketFault
from .errors import HdfsRecoveryError, LeaseAlreadyHeld, StaleNameNodeEpoch
from .models import Ack, Packet, Pipeline, PipelineState, Violation, sha256_hex
from .recovery import RecoveryCoordinator


CANONICAL_PATH = "/data/hdfs-write.dat"
UNRELATED_PATH = "/data/unrelated-normal.log"


@dataclass
class ScenarioConfig:
    name: str = "canonical"
    seed: int = 20261212
    packet_count: int = 9
    packet_size: int = 256
    acked_count: int = 7
    fault_node: str = "dn-2"
    recovery_delay_ms: float = 220.0
    event_delay_ms: float = 20.0
    stale_packets: int = 1
    stale_acks: int = 1
    stale_closes: int = 1
    old_generation_reuse: bool = True
    second_holder_attempts: int = 2
    unrelated_writes: bool = True

    def validate(self) -> None:
        if self.packet_count < 4:
            raise ValueError("packet_count must be at least 4")
        if not (2 <= self.acked_count < self.packet_count):
            raise ValueError("acked_count must leave at least one unacked packet")
        if self.packet_size <= 0:
            raise ValueError("packet_size must be positive")
        if self.recovery_delay_ms < 0 or self.event_delay_ms < 0:
            raise ValueError("delays must be non-negative")

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class ScenarioResult:
    name: str
    config: ScenarioConfig
    ok: bool
    checks: List[Dict[str, Any]] = field(default_factory=list)
    summary: Dict[str, Any] = field(default_factory=dict)
    violations: List[Violation] = field(default_factory=list)
    cluster: Optional[HdfsCluster] = None
    wall_ms: float = 0.0

    def check(self, name: str, passed: bool, code: str = "INVARIANT_FAILED",
              message: str = "", **details: Any) -> bool:
        self.checks.append({
            "name": name,
            "passed": bool(passed),
            "code": code if not passed else "OK",
            "message": message,
            "details": details,
        })
        if not passed:
            violation = Violation(
                code=code,
                message=message or name,
                time_ms=self.cluster.now_ms() if self.cluster else 0.0,
                component="scenario",
                details=details,
            )
            self.violations.append(violation)
            if self.cluster is not None:
                self.cluster.violations.append(violation)
        return bool(passed)

    def to_report(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "ok": self.ok,
            "wall_ms": round(self.wall_ms, 3),
            "config": self.config.to_dict(),
            "checks": self.checks,
            "summary": self.summary,
            "violations": [item.to_dict() for item in self.violations],
        }


def deterministic_chunks(count: int, size: int, seed: int) -> List[bytes]:
    chunks = []
    for index in range(count):
        chunks.append(bytes(
            ((index * 37 + offset * 11 + seed) & 0xFF)
            for offset in range(size)
        ))
    return chunks


def run_canonical_scenario() -> ScenarioResult:
    return run_incident(ScenarioConfig(name="canonical"))


def make_chaos_config(seed: int) -> ScenarioConfig:
    rng = random.Random(seed)
    packet_count = rng.randint(8, 16)
    acked_count = rng.randint(2, packet_count - 2)
    return ScenarioConfig(
        name=f"chaos-{seed:04d}",
        seed=seed,
        packet_count=packet_count,
        packet_size=rng.choice([64, 128, 256]),
        acked_count=acked_count,
        fault_node=rng.choice(["dn-2", "dn-3"]),
        recovery_delay_ms=rng.uniform(20.0, 240.0),
        event_delay_ms=rng.uniform(1.0, 12.0),
        stale_packets=rng.randint(1, 3),
        stale_acks=rng.randint(1, 3),
        stale_closes=rng.randint(0, 2),
        old_generation_reuse=True,
        second_holder_attempts=rng.randint(1, 2),
        unrelated_writes=True,
    )


def run_chaos_case(seed: int) -> ScenarioResult:
    return run_incident(make_chaos_config(seed))


def run_incident(config: ScenarioConfig) -> ScenarioResult:
    config.validate()
    started = time.perf_counter()
    cluster = HdfsCluster()
    recovery_coordinator = RecoveryCoordinator(cluster)
    result = ScenarioResult(name=config.name, config=config, ok=False, cluster=cluster)

    path = CANONICAL_PATH if config.name == "canonical" else f"/data/chaos-{config.seed}.dat"
    other_path = UNRELATED_PATH if config.name == "canonical" else f"/data/unrelated-{config.seed}.log"
    chunks = deterministic_chunks(config.packet_count, config.packet_size, config.seed)
    expected = b"".join(chunks)
    confirmed_offset = config.acked_count * config.packet_size
    total_length = len(expected)
    counters_before = dict(cluster.counters)

    client_a = cluster.create_writer(path, "client-a")
    old_pipeline = cluster.create_pipeline(client_a)
    cluster.advance(config.event_delay_ms)

    for seq in range(config.acked_count):
        ack = client_a.send_data(seq, chunks[seq], offset=seq * config.packet_size)
        result.check(
            f"valid-ack-seq-{seq}",
            ack.status == "OK" and ack.offset == (seq + 1) * config.packet_size,
            code="VALID_ACK_MISMATCH",
            message="valid pipeline ack did not advance contiguous offset",
            seq=seq,
            ack_offset=ack.offset,
        )
        cluster.advance(config.event_delay_ms)

    break_caught = False
    try:
        client_a.send_data(
            config.acked_count,
            chunks[config.acked_count],
            offset=confirmed_offset,
            fault=PacketFault(fail_before_node=config.fault_node),
        )
    except Exception as exc:
        break_caught = type(exc).__name__ == "PipelineBroken"
        result.summary["break_error"] = getattr(exc, "code", type(exc).__name__)
    result.check(
        "pipeline-break-injected",
        break_caught and old_pipeline.state.value == "BROKEN",
        code="PIPELINE_BREAK_NOT_OBSERVED",
        message="the injected pipeline interruption must break the old pipeline",
        pipeline_state=old_pipeline.state.value,
    )

    pre_recovery_lengths = {
        dn.dn_id: dn.replicas[client_a.block.block_id].length
        for dn in cluster.data_nodes.values()
        if client_a.block.block_id in dn.replicas
    }
    result.summary["pre_recovery_lengths"] = pre_recovery_lengths

    second_open_rejected = 0
    for attempt in range(config.second_holder_attempts):
        try:
            cluster.reopen_writer(path, f"client-b-{attempt}")
        except LeaseAlreadyHeld:
            second_open_rejected += 1
        except HdfsRecoveryError:
            second_open_rejected += 1
        cluster.advance(config.event_delay_ms)
    result.check(
        "second-holder-rejected-before-recovery",
        second_open_rejected == config.second_holder_attempts,
        code="DUPLICATE_LEASE_OWNER",
        message="a second holder cannot acquire the file while recovery/owner is active",
        rejected=second_open_rejected,
        expected=config.second_holder_attempts,
    )

    cluster.advance(config.event_delay_ms)
    recovery = recovery_coordinator.request_recovery(
        path=path,
        block_id=client_a.block.block_id,
        client_id="client-a",
        known_acked_offset=confirmed_offset,
        nn_epoch=cluster.nn.nn_epoch,
    )
    result.summary["recovery_id"] = recovery.recovery_id
    result.summary["old_generation_stamp"] = recovery.old_generation_stamp
    result.summary["new_generation_stamp"] = recovery.new_generation_stamp
    result.summary["old_lease_epoch"] = recovery.old_lease_epoch
    result.summary["new_lease_epoch"] = recovery.new_lease_epoch
    result.check(
        "recovery-mints-new-generation",
        recovery.new_generation_stamp > recovery.old_generation_stamp
        and recovery.new_lease_epoch > recovery.old_lease_epoch,
        code="OLD_GENERATION_REUSED",
        message="recovery must mint a new block generation and lease fencing epoch",
    )

    cluster.advance(config.recovery_delay_ms)
    old_nn_epoch = cluster.nn.nn_epoch
    new_nn_epoch = cluster.nn.failover("nn-standby-2")
    stale_nn_rejected = 0
    try:
        recovery_coordinator.collect_evidence(recovery.recovery_id, old_nn_epoch)
    except StaleNameNodeEpoch:
        stale_nn_rejected += 1
    result.check(
        "old-nn-recovery-command-fenced",
        stale_nn_rejected == 1 and new_nn_epoch == old_nn_epoch + 1,
        code="STALE_NAMENODE_EPOCH",
        message="recovery command from the old NameNode epoch must be rejected",
    )

    cluster.advance(config.recovery_delay_ms)
    evidence = recovery_coordinator.collect_evidence(
        recovery.recovery_id, new_nn_epoch
    )
    result.summary["evidence_lengths"] = [item.length for item in evidence]
    result.check(
        "recovery-quorum-evidence",
        len(evidence) >= cluster.limits.min_recovery_replicas,
        code="RECOVERY_QUORUM_ERROR",
        message="recovery needs enough verified replica reports",
        evidence_count=len(evidence),
    )

    cluster.advance(config.recovery_delay_ms)
    recovered, decision_length, decision_checksum = recovery_coordinator.decide(
        recovery.recovery_id, new_nn_epoch
    )
    client_a.adopt_recovery(recovered)
    result.summary["recovery_duration_ms"] = recovered.duration_ms
    result.check(
        "recovery-within-10-seconds",
        recovered.duration_ms is not None and recovered.duration_ms <= 10_000,
        code="RECOVERY_TIMEOUT",
        message="lease recovery must converge within the 10 second budget",
        duration_ms=recovered.duration_ms,
    )
    result.check(
        "recovery-decision-matches-acknowledged-prefix",
        decision_length == confirmed_offset and decision_checksum == sha256_hex(expected[:confirmed_offset]),
        code="CONFIRMED_PREFIX_LOST",
        message="recovery must commit exactly the common verified acknowledged prefix",
        decision_length=decision_length,
        confirmed_offset=confirmed_offset,
    )
    result.check(
        "recovery-terminal",
        recovered.state.value == "COMPLETED"
        and cluster.nn.get_block(client_a.block.block_id).state.value == "UNDER_CONSTRUCTION",
        code="RECOVERY_NOT_TERMINAL",
        message="recovery must end in an explicit completed state",
        state=recovered.state.value,
    )

    stale_packet_rejected = 0
    stale_ack_rejected = 0
    stale_close_rejected = 0
    generation_reuse_rejected = 0
    old_pipeline_id = old_pipeline.pipeline_id
    old_pipeline_epoch = old_pipeline.epoch

    for stale_index in range(config.stale_packets):
        stale_seq = config.packet_count - 1 - stale_index
        stale_packet = Packet(
            packet_id=cluster.next_packet_id(f"stale-old-{stale_index}"),
            seq=stale_seq,
            block_id=client_a.block.block_id,
            generation_stamp=recovered.old_generation_stamp,
            pipeline_id=old_pipeline_id,
            pipeline_epoch=old_pipeline_epoch,
            lease_id=client_a.lease_id,
            lease_epoch=recovered.old_lease_epoch,
            offset=stale_seq * config.packet_size,
            data=chunks[stale_seq],
            created_ms=cluster.now_ms(),
        )
        try:
            cluster.submit_packet(stale_packet)
        except HdfsRecoveryError:
            stale_packet_rejected += 1

    if config.old_generation_reuse:
        rogue = Pipeline(
            pipeline_id="pipe-rogue-reuse-gs",
            block_id=client_a.block.block_id,
            generation_stamp=recovered.old_generation_stamp,
            epoch=99001,
            lease_id=client_a.lease_id,
            lease_epoch=recovered.old_lease_epoch,
            node_ids=[node.dn_id for node in cluster.data_nodes.values()],
            created_ms=cluster.now_ms(),
        )
        cluster.inventory.pipelines.put(rogue.pipeline_id, rogue)
        rogue_packet = Packet(
            packet_id=cluster.next_packet_id("rogue-reuse"),
            seq=config.acked_count,
            block_id=client_a.block.block_id,
            generation_stamp=recovered.old_generation_stamp,
            pipeline_id=rogue.pipeline_id,
            pipeline_epoch=rogue.epoch,
            lease_id=client_a.lease_id,
            lease_epoch=recovered.old_lease_epoch,
            offset=confirmed_offset,
            data=chunks[config.acked_count],
            created_ms=cluster.now_ms(),
        )
        try:
            cluster.submit_packet(rogue_packet)
        except HdfsRecoveryError:
            generation_reuse_rejected += 1
        rogue.state = PipelineState.FENCED
        cluster.inventory.pipelines.put(rogue.pipeline_id, rogue)

    for ack_index in range(config.stale_acks):
        stale_seq = config.packet_count - 1 - ack_index
        stale_ack = Ack(
            ack_id=f"ack-stale-{ack_index:03d}",
            packet_id=f"pkt-old-{stale_seq}",
            seq=stale_seq,
            block_id=client_a.block.block_id,
            generation_stamp=recovered.old_generation_stamp,
            pipeline_id=old_pipeline_id,
            pipeline_epoch=old_pipeline_epoch,
            lease_id=client_a.lease_id,
            lease_epoch=recovered.old_lease_epoch,
            offset=(stale_seq + 1) * config.packet_size,
            status="OK",
            checksum=sha256_hex(chunks[stale_seq]),
            received_ms=cluster.now_ms(),
            claimed_length=total_length,
        )
        if not client_a.handle_ack(stale_ack):
            stale_ack_rejected += 1

    for close_index in range(config.stale_closes):
        stale_close = Packet(
            packet_id=cluster.next_packet_id(f"stale-close-{close_index}"),
            seq=10_000 + close_index,
            block_id=client_a.block.block_id,
            generation_stamp=recovered.old_generation_stamp,
            pipeline_id=old_pipeline_id,
            pipeline_epoch=old_pipeline_epoch,
            lease_id=client_a.lease_id,
            lease_epoch=recovered.old_lease_epoch,
            offset=total_length,
            data=b"",
            kind="CLOSE",
            created_ms=cluster.now_ms(),
        )
        try:
            cluster.submit_packet(stale_close)
        except HdfsRecoveryError:
            stale_close_rejected += 1

    result.check(
        "stale-old-packets-rejected",
        stale_packet_rejected == config.stale_packets,
        code="STALE_PACKET_APPENDED",
        message="late packets carrying old pipeline/GS/lease must not append",
        rejected=stale_packet_rejected,
        expected=config.stale_packets,
    )
    result.check(
        "old-generation-reuse-rejected",
        generation_reuse_rejected == 1,
        code="OLD_GENERATION_REUSED",
        message="a new pipeline that reuses an old GS must be fenced by NN block state",
        rejected=generation_reuse_rejected,
    )
    result.check(
        "stale-old-acks-rejected",
        stale_ack_rejected == config.stale_acks
        and client_a.acked_offset == confirmed_offset,
        code="STALE_ACK_ACCEPTED",
        message="old pipeline acks must not advance client completion state",
        rejected=stale_ack_rejected,
        acked_offset=client_a.acked_offset,
    )
    result.check(
        "stale-old-closes-rejected",
        stale_close_rejected == config.stale_closes,
        code="STALE_CLOSE_ACCEPTED",
        message="old close requests cannot commit the recovered block",
        rejected=stale_close_rejected,
        expected=config.stale_closes,
    )

    second_after_recovery = 0
    try:
        cluster.reopen_writer(path, "client-b-after-recovery")
    except LeaseAlreadyHeld:
        second_after_recovery += 1
    except HdfsRecoveryError:
        second_after_recovery += 1
    result.check(
        "second-holder-fenced-while-a-active",
        second_after_recovery == 1,
        code="DUPLICATE_LEASE_OWNER",
        message="the recovered lease still has exactly one active owner",
    )

    cluster.advance(config.event_delay_ms)
    new_pipeline = client_a.create_new_pipeline()
    result.check(
        "new-pipeline-uses-new-generation",
        new_pipeline.generation_stamp == recovered.new_generation_stamp
        and client_a.lease_epoch == recovered.new_lease_epoch,
        code="OLD_GENERATION_REUSED",
        message="the replacement pipeline must bind the new GS and lease epoch",
        pipeline_generation=new_pipeline.generation_stamp,
        lease_epoch=client_a.lease_epoch,
    )

    for seq in range(config.acked_count, config.packet_count):
        ack = client_a.send_data(seq, chunks[seq], offset=seq * config.packet_size)
        result.check(
            f"resume-packet-seq-{seq}",
            ack.generation_stamp == recovered.new_generation_stamp
            and ack.offset == (seq + 1) * config.packet_size,
            code="RESUME_WRITE_FAILED",
            message="unacknowledged suffix must be resent through the fenced pipeline",
            seq=seq,
        )
        cluster.advance(config.event_delay_ms)

    close_info = client_a.close_write(total_length)
    result.check(
        "original-write-closed-complete",
        client_a.closed and close_info["checksum"] == sha256_hex(expected),
        code="PARTIAL_BLOCK_SUCCESS",
        message="the complete intended block must close with matching checksum",
        checksum=close_info["checksum"],
    )
    actual = cluster.read_path(path)
    result.check(
        "confirmed-and-resumed-data-readable",
        actual == expected and sha256_hex(actual) == sha256_hex(expected),
        code="CONFIRMED_DATA_CORRUPTED",
        message="all acknowledged and resumed bytes must be complete and readable",
        expected_length=len(expected),
        actual_length=len(actual),
        actual_checksum=sha256_hex(actual),
    )

    b_payload = b"SECOND-HOLDER-APPEND-" * 18
    client_b = cluster.reopen_writer(path, "client-b")
    client_b.block = cluster.nn.allocate_block(client_b.inode)
    pipeline_b = cluster.create_pipeline(client_b)
    client_b.send_data(0, b_payload, offset=0)
    client_b.close_write(len(b_payload))
    full_after_b = cluster.read_path(path)
    result.check(
        "second-holder-appends-without-overwrite",
        full_after_b[: len(expected)] == expected
        and full_after_b[len(expected):] == b_payload
        and pipeline_b.generation_stamp != recovered.old_generation_stamp,
        code="CONFIRMED_DATA_OVERWRITTEN",
        message="a later lease holder must append at the metadata end, not overwrite prefix",
        full_length=len(full_after_b),
        b_length=len(b_payload),
    )

    if config.unrelated_writes:
        other_chunks = deterministic_chunks(6, 128, config.seed + 777)
        other_expected = b"".join(other_chunks)
        client_c = cluster.create_writer(other_path, "client-c")
        cluster.create_pipeline(client_c, node_ids=["dn-1", "dn-2", "dn-3"])
        for seq, chunk in enumerate(other_chunks):
            client_c.send_data(seq, chunk, offset=seq * 128)
        client_c.close_write(len(other_expected))
        other_actual = cluster.read_path(other_path)
        result.check(
            "unrelated-files-remain-writable",
            other_actual == other_expected,
            code="UNAFFECTED_FILE_FAILED",
            message="incident isolation must not block unrelated filesystem writes",
            path=other_path,
            length=len(other_actual),
        )

    issues = cluster.check_invariants()
    result.check(
        "cluster-invariants-clean",
        not issues,
        code="METADATA_LENGTH_MISMATCH",
        message="metadata lengths, generations, leases and memory budgets must be consistent",
        issues=issues,
    )

    result.summary.update({
        "counters": dict(cluster.counters),
        "resource_stats": cluster.resource_stats(),
        "stale_packet_rejected": stale_packet_rejected,
        "stale_ack_rejected": stale_ack_rejected,
        "stale_close_rejected": stale_close_rejected,
        "old_generation_reuse_rejected": generation_reuse_rejected,
        "second_holder_open_rejected": second_open_rejected + second_after_recovery,
        "stale_nn_epoch_rejected": stale_nn_rejected,
        "final_path_length": len(cluster.read_path(path)),
        "unrelated_path_length": len(cluster.read_path(other_path)) if config.unrelated_writes else 0,
    })
    result.wall_ms = (time.perf_counter() - started) * 1000.0
    result.summary["wall_ms"] = round(result.wall_ms, 3)
    result.ok = all(check["passed"] for check in result.checks)
    return result
