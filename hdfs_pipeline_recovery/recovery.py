"""Bounded lease-recovery coordinator with single-flight terminal decisions."""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from .errors import RecoveryQuorumError
from .models import (
    PendingReplication,
    RecoveryRecord,
    RecoveryState,
    ReplicaEvidence,
    sha256_hex,
)


class RecoveryCoordinator:
    def __init__(self, cluster: Any) -> None:
        self.cluster = cluster
        self.evidence: Dict[str, List[ReplicaEvidence]] = {}

    def request_recovery(
        self,
        path: str,
        block_id: str,
        client_id: str,
        known_acked_offset: int = 0,
        nn_epoch: int | None = None,
    ) -> RecoveryRecord:
        cluster = self.cluster
        epoch = cluster.nn.nn_epoch if nn_epoch is None else nn_epoch
        recovery = cluster.nn.begin_recovery(
            path=path,
            block_id=block_id,
            client_id=client_id,
            nn_epoch=epoch,
            known_acked_offset=known_acked_offset,
        )
        cluster.pipelines.fence_block(block_id, cluster.now_ms())
        node_ids = [node.dn_id for node in cluster.data_nodes.values()]
        task = PendingReplication(
            task_id=f"pending-{recovery.recovery_id}",
            block_id=block_id,
            generation_stamp=recovery.new_generation_stamp,
            recovery_id=recovery.recovery_id,
            target_length=known_acked_offset,
            node_ids=node_ids,
            created_ms=cluster.now_ms(),
        )
        cluster.inventory.pending_blocks.put(task.task_id, task)
        recovery.state = RecoveryState.COLLECTING
        recovery.add_phase("collecting-replica-evidence", cluster.now_ms())
        cluster.emit(
            "recovery-started",
            "LEASE_RECOVERY_STARTED",
            "recovery",
            f"recovery {recovery.recovery_id} for {block_id}",
            recovery_id=recovery.recovery_id,
            old_generation_stamp=recovery.old_generation_stamp,
            new_generation_stamp=recovery.new_generation_stamp,
            deadline_ms=recovery.deadline_ms,
        )
        return recovery

    def collect_evidence(
        self,
        recovery_id: str,
        nn_epoch: int,
    ) -> List[ReplicaEvidence]:
        cluster = self.cluster
        cluster.nn.check_nn_epoch(nn_epoch)
        recovery = cluster.nn.recoveries[recovery_id]
        evidence: List[ReplicaEvidence] = []
        for node in cluster.data_nodes.values():
            if recovery.block_id in node.replicas:
                evidence.append(node.evidence(recovery.block_id, cluster.now_ms()))
        self.evidence[recovery_id] = evidence
        recovery.add_phase(
            "evidence-collected",
            cluster.now_ms(),
            replicas=len(evidence),
            lengths=[item.length for item in evidence],
        )
        cluster.emit(
            "recovery-evidence",
            "RECOVERY_EVIDENCE_COLLECTED",
            "recovery",
            f"collected {len(evidence)} replica reports",
            recovery_id=recovery_id,
            lengths=[item.length for item in evidence],
        )
        return evidence

    def _common_prefix_checksum(self, block_id: str, length: int) -> str:
        samples = []
        for node in self.cluster.data_nodes.values():
            replica = node.replicas.get(block_id)
            if replica is None:
                continue
            samples.append(replica.read(0, length))
        if not samples:
            raise RecoveryQuorumError("no replicas available for recovery decision")
        first = samples[0]
        if any(sample != first for sample in samples[1:]):
            raise RecoveryQuorumError(
                "replica prefixes diverge before recovery length",
                details={"block_id": block_id, "length": length},
            )
        return sha256_hex(first)

    def decide(
        self,
        recovery_id: str,
        nn_epoch: int,
        continue_writing: bool = True,
    ) -> Tuple[RecoveryRecord, int, str]:
        cluster = self.cluster
        cluster.nn.check_nn_epoch(nn_epoch)
        recovery = cluster.nn.adopt_recovery(recovery_id, nn_epoch)
        evidence = self.evidence.get(recovery_id, [])
        valid = [
            item
            for item in evidence
            if item.healthy and item.generation_stamp == recovery.old_generation_stamp
        ]
        required = cluster.limits.min_recovery_replicas
        if len(valid) < required:
            cluster.nn.fail_recovery(recovery_id, "RECOVERY_QUORUM_ERROR")
            cluster.inventory.pending_blocks.pop(f"pending-{recovery_id}")
            raise RecoveryQuorumError(
                "not enough valid replicas for recovery",
                details={"valid": len(valid), "required": required},
            )

        decision_length = min(item.length for item in valid)
        if decision_length < recovery.known_acked_offset:
            cluster.nn.fail_recovery(recovery_id, "CONFIRMED_DATA_MISSING")
            cluster.inventory.pending_blocks.pop(f"pending-{recovery_id}")
            raise RecoveryQuorumError(
                "recovered prefix is shorter than acknowledged data",
                details={
                    "decision_length": decision_length,
                    "known_acked_offset": recovery.known_acked_offset,
                },
            )
        checksum = self._common_prefix_checksum(recovery.block_id, decision_length)
        for item in valid:
            replica = cluster.data_nodes.get(item.dn_id).replicas[recovery.block_id]
            replica.adopt_recovery(recovery.new_generation_stamp, decision_length)

        task = cluster.inventory.pending_blocks.get(f"pending-{recovery_id}")
        if task is not None:
            task.target_length = decision_length
            cluster.inventory.pending_blocks.put(task.task_id, task)

        recovery = cluster.nn.complete_recovery(
            recovery,
            decision_length,
            checksum,
            len(valid),
            cluster.now_ms(),
            continue_writing=continue_writing,
        )
        cluster.inventory.pending_blocks.pop(f"pending-{recovery_id}")
        released_packets = cluster.release_block_packets(recovery.block_id)
        cluster.emit(
            "recovery-completed",
            "RECOVERY_COMPLETED",
            "recovery",
            f"recovery committed length={decision_length} "
            f"generation={recovery.new_generation_stamp}",
            recovery_id=recovery.recovery_id,
            decision_length=decision_length,
            generation_stamp=recovery.new_generation_stamp,
            duration_ms=recovery.duration_ms,
            released_packets=released_packets,
        )
        return recovery, decision_length, checksum

    def fail(self, recovery_id: str, error_code: str) -> RecoveryRecord:
        recovery = self.cluster.nn.fail_recovery(recovery_id, error_code)
        self.cluster.inventory.pending_blocks.pop(f"pending-{recovery_id}")
        self.cluster.emit("recovery-failed", error_code, "recovery",
                          f"recovery {recovery_id} failed", recovery_id=recovery_id)
        return recovery
