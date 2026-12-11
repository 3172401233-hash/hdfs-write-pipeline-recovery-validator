"""Domain models for the deterministic HDFS write-pipeline recovery model."""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set


def sha256_hex(data: bytes | bytearray) -> str:
    return hashlib.sha256(bytes(data)).hexdigest()


class Clock:
    def now_ms(self) -> float:
        raise NotImplementedError

    def advance(self, milliseconds: float) -> None:
        raise NotImplementedError


class VirtualClock(Clock):
    def __init__(self, start_ms: float = 1_000_000.0):
        self._now = float(start_ms)

    def now_ms(self) -> float:
        return self._now

    def advance(self, milliseconds: float) -> None:
        self._now += max(0.0, float(milliseconds))


class SystemClock(Clock):
    def __init__(self) -> None:
        self._start = time.perf_counter()

    def now_ms(self) -> float:
        return (time.perf_counter() - self._start) * 1000.0

    def advance(self, milliseconds: float) -> None:
        time.sleep(max(0.0, milliseconds) / 1000.0)


class LeaseState(str, Enum):
    ACTIVE = "ACTIVE"
    RECOVERING = "RECOVERING"
    SUPERSEDED = "SUPERSEDED"
    EXPIRED = "EXPIRED"
    CLOSED = "CLOSED"


class PipelineState(str, Enum):
    ESTABLISHING = "ESTABLISHING"
    ACTIVE = "ACTIVE"
    BROKEN = "BROKEN"
    RECOVERING = "RECOVERING"
    FENCED = "FENCED"
    CLOSED = "CLOSED"


class BlockState(str, Enum):
    UNDER_CONSTRUCTION = "UNDER_CONSTRUCTION"
    UNDER_RECOVERY = "UNDER_RECOVERY"
    COMMITTED = "COMMITTED"
    COMPLETE = "COMPLETE"
    FAILED = "FAILED"


class FileState(str, Enum):
    OPEN = "OPEN"
    RECOVERING = "RECOVERING"
    CLOSED = "CLOSED"
    FAILED = "FAILED"


class RecoveryState(str, Enum):
    REQUESTED = "REQUESTED"
    FENCING = "FENCING"
    COLLECTING = "COLLECTING"
    DECIDING = "DECIDING"
    COMMITTING = "COMMITTING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class AckStatus(str, Enum):
    OK = "OK"
    STALE = "STALE"
    REJECTED = "REJECTED"


class PacketKind(str, Enum):
    DATA = "DATA"
    CLOSE = "CLOSE"


@dataclass
class AuditEvent:
    sequence: int
    time_ms: float
    kind: str
    code: str
    component: str
    message: str
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "sequence": self.sequence,
            "time_ms": self.time_ms,
            "kind": self.kind,
            "code": self.code,
            "component": self.component,
            "message": self.message,
            "details": self.details,
        }


@dataclass
class Packet:
    packet_id: str
    seq: int
    block_id: str
    generation_stamp: int
    pipeline_id: str
    pipeline_epoch: int
    lease_id: str
    lease_epoch: int
    offset: int
    data: bytes = b""
    checksum: str = ""
    kind: str = PacketKind.DATA.value
    created_ms: float = 0.0

    def __post_init__(self) -> None:
        if not self.checksum and self.kind == PacketKind.DATA.value:
            self.checksum = sha256_hex(self.data)

    @property
    def memory_bytes(self) -> int:
        return (
            128
            + len(self.data)
            + len(self.packet_id)
            + len(self.block_id)
            + len(self.pipeline_id)
            + len(self.lease_id)
            + len(self.checksum)
        )

    def to_dict(self, include_data: bool = False) -> Dict[str, Any]:
        result = {
            "packet_id": self.packet_id,
            "seq": self.seq,
            "block_id": self.block_id,
            "generation_stamp": self.generation_stamp,
            "pipeline_id": self.pipeline_id,
            "pipeline_epoch": self.pipeline_epoch,
            "lease_id": self.lease_id,
            "lease_epoch": self.lease_epoch,
            "offset": self.offset,
            "length": len(self.data),
            "checksum": self.checksum,
            "kind": self.kind,
            "created_ms": self.created_ms,
        }
        if include_data:
            result["data_hex"] = self.data.hex()
        return result


@dataclass
class Ack:
    ack_id: str
    packet_id: str
    seq: int
    block_id: str
    generation_stamp: int
    pipeline_id: str
    pipeline_epoch: int
    lease_id: str
    lease_epoch: int
    offset: int
    status: str = AckStatus.OK.value
    checksum: str = ""
    received_ms: float = 0.0
    claimed_length: Optional[int] = None

    @property
    def memory_bytes(self) -> int:
        return 160 + len(self.ack_id) + len(self.packet_id) + len(self.pipeline_id)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ack_id": self.ack_id,
            "packet_id": self.packet_id,
            "seq": self.seq,
            "block_id": self.block_id,
            "generation_stamp": self.generation_stamp,
            "pipeline_id": self.pipeline_id,
            "pipeline_epoch": self.pipeline_epoch,
            "lease_id": self.lease_id,
            "lease_epoch": self.lease_epoch,
            "offset": self.offset,
            "status": self.status,
            "checksum": self.checksum,
            "received_ms": self.received_ms,
            "claimed_length": self.claimed_length,
        }


@dataclass
class Lease:
    lease_id: str
    path: str
    client_id: str
    epoch: int = 1
    state: LeaseState = LeaseState.ACTIVE
    created_ms: float = 0.0
    expires_ms: float = 0.0
    renewed_ms: float = 0.0
    recovery_id: Optional[str] = None

    @property
    def memory_bytes(self) -> int:
        return 160 + len(self.lease_id) + len(self.path) + len(self.client_id)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "lease_id": self.lease_id,
            "path": self.path,
            "client_id": self.client_id,
            "epoch": self.epoch,
            "state": self.state.value if isinstance(self.state, LeaseState) else self.state,
            "created_ms": self.created_ms,
            "expires_ms": self.expires_ms,
            "renewed_ms": self.renewed_ms,
            "recovery_id": self.recovery_id,
        }


@dataclass
class Pipeline:
    pipeline_id: str
    block_id: str
    generation_stamp: int
    epoch: int
    lease_id: str
    lease_epoch: int
    node_ids: List[str] = field(default_factory=list)
    state: PipelineState = PipelineState.ACTIVE
    created_ms: float = 0.0
    broken_ms: Optional[float] = None
    last_ack_seq: int = -1
    contiguous_ack_offset: int = 0
    accepted_sequences: Set[int] = field(default_factory=set)
    rejected_count: int = 0

    @property
    def memory_bytes(self) -> int:
        return 256 + sum(32 + len(node_id) for node_id in self.node_ids)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "pipeline_id": self.pipeline_id,
            "block_id": self.block_id,
            "generation_stamp": self.generation_stamp,
            "epoch": self.epoch,
            "lease_id": self.lease_id,
            "lease_epoch": self.lease_epoch,
            "node_ids": list(self.node_ids),
            "state": self.state.value if isinstance(self.state, PipelineState) else self.state,
            "created_ms": self.created_ms,
            "broken_ms": self.broken_ms,
            "last_ack_seq": self.last_ack_seq,
            "contiguous_ack_offset": self.contiguous_ack_offset,
            "accepted_sequences": sorted(self.accepted_sequences),
            "rejected_count": self.rejected_count,
        }


@dataclass
class ReplicaEvidence:
    dn_id: str
    block_id: str
    generation_stamp: int
    length: int
    checksum: str
    healthy: bool = True
    reported_ms: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "dn_id": self.dn_id,
            "block_id": self.block_id,
            "generation_stamp": self.generation_stamp,
            "length": self.length,
            "checksum": self.checksum,
            "healthy": self.healthy,
            "reported_ms": self.reported_ms,
        }


@dataclass
class PendingReplication:
    task_id: str
    block_id: str
    generation_stamp: int
    recovery_id: str
    target_length: int
    node_ids: List[str] = field(default_factory=list)
    created_ms: float = 0.0

    @property
    def memory_bytes(self) -> int:
        return 192 + self.target_length + sum(32 + len(node_id) for node_id in self.node_ids)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "block_id": self.block_id,
            "generation_stamp": self.generation_stamp,
            "recovery_id": self.recovery_id,
            "target_length": self.target_length,
            "node_ids": list(self.node_ids),
            "created_ms": self.created_ms,
        }


@dataclass
class BlockRecord:
    block_id: str
    path: str
    generation_stamp: int
    state: BlockState = BlockState.UNDER_CONSTRUCTION
    length: int = 0
    committed_length: int = 0
    checksum: str = ""
    recovery_id: Optional[str] = None
    created_ms: float = 0.0
    updated_ms: float = 0.0

    @property
    def memory_bytes(self) -> int:
        return 192 + len(self.block_id) + len(self.path) + len(self.checksum)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "block_id": self.block_id,
            "path": self.path,
            "generation_stamp": self.generation_stamp,
            "state": self.state.value if isinstance(self.state, BlockState) else self.state,
            "length": self.length,
            "committed_length": self.committed_length,
            "checksum": self.checksum,
            "recovery_id": self.recovery_id,
            "created_ms": self.created_ms,
            "updated_ms": self.updated_ms,
        }


@dataclass
class FileINode:
    path: str
    file_id: str
    state: FileState = FileState.OPEN
    lease_id: Optional[str] = None
    file_epoch: int = 1
    block_ids: List[str] = field(default_factory=list)
    length: int = 0
    created_ms: float = 0.0
    updated_ms: float = 0.0

    @property
    def memory_bytes(self) -> int:
        return 160 + len(self.path) + len(self.file_id) + sum(len(block_id) for block_id in self.block_ids)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "path": self.path,
            "file_id": self.file_id,
            "state": self.state.value if isinstance(self.state, FileState) else self.state,
            "lease_id": self.lease_id,
            "file_epoch": self.file_epoch,
            "block_ids": list(self.block_ids),
            "length": self.length,
            "created_ms": self.created_ms,
            "updated_ms": self.updated_ms,
        }


@dataclass
class RecoveryRecord:
    recovery_id: str
    path: str
    block_id: str
    nn_epoch: int
    client_id: str
    state: RecoveryState = RecoveryState.REQUESTED
    started_ms: float = 0.0
    deadline_ms: float = 0.0
    old_generation_stamp: int = 0
    new_generation_stamp: int = 0
    old_lease_epoch: int = 0
    new_lease_epoch: int = 0
    known_acked_offset: int = 0
    decision_length: Optional[int] = None
    decision_checksum: str = ""
    quorum_replicas: int = 0
    attempts: int = 1
    completed_ms: Optional[float] = None
    error_code: str = ""
    phase_events: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def duration_ms(self) -> Optional[float]:
        if self.completed_ms is None:
            return None
        return max(0.0, self.completed_ms - self.started_ms)

    def add_phase(self, phase: str, now_ms: float, **details: Any) -> None:
        self.phase_events.append({"phase": phase, "time_ms": now_ms, "details": details})

    def to_dict(self) -> Dict[str, Any]:
        return {
            "recovery_id": self.recovery_id,
            "path": self.path,
            "block_id": self.block_id,
            "nn_epoch": self.nn_epoch,
            "client_id": self.client_id,
            "state": self.state.value if isinstance(self.state, RecoveryState) else self.state,
            "started_ms": self.started_ms,
            "deadline_ms": self.deadline_ms,
            "duration_ms": self.duration_ms,
            "old_generation_stamp": self.old_generation_stamp,
            "new_generation_stamp": self.new_generation_stamp,
            "old_lease_epoch": self.old_lease_epoch,
            "new_lease_epoch": self.new_lease_epoch,
            "known_acked_offset": self.known_acked_offset,
            "decision_length": self.decision_length,
            "decision_checksum": self.decision_checksum,
            "quorum_replicas": self.quorum_replicas,
            "attempts": self.attempts,
            "completed_ms": self.completed_ms,
            "error_code": self.error_code,
            "phase_events": list(self.phase_events),
        }


@dataclass
class Violation:
    code: str
    message: str
    time_ms: float
    component: str = "validator"
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "time_ms": self.time_ms,
            "component": self.component,
            "details": self.details,
        }


@dataclass
class WriteResult:
    path: str
    success: bool
    bytes_written: int
    block_ids: List[str] = field(default_factory=list)
    generation_stamps: Dict[str, int] = field(default_factory=dict)
    acknowledged_offset: int = 0
    recovery_ids: List[str] = field(default_factory=list)
    rejected_events: int = 0
    duration_ms: float = 0.0
    error_code: str = ""
    message: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "path": self.path,
            "success": self.success,
            "bytes_written": self.bytes_written,
            "block_ids": list(self.block_ids),
            "generation_stamps": dict(self.generation_stamps),
            "acknowledged_offset": self.acknowledged_offset,
            "recovery_ids": list(self.recovery_ids),
            "rejected_events": self.rejected_events,
            "duration_ms": self.duration_ms,
            "error_code": self.error_code,
            "message": self.message,
        }
