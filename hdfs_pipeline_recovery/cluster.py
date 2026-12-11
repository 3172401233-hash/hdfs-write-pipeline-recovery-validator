"""In-process HDFS cluster: NameNode authority, DataNodes and pipeline gate."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import threading
from typing import Any, Dict, List, Optional

from .authority import NameNode
from .bounded import MemoryLimits
from .errors import (
    BlockCommitError,
    HdfsRecoveryError,
    MetadataLengthMismatch,
    PipelineBroken,
    ReadVerificationError,
)
from .models import (
    Ack,
    AuditEvent,
    BlockState,
    Clock,
    Packet,
    PipelineState,
    VirtualClock,
    Violation,
    sha256_hex,
)
from .pipeline import PipelineManager
from .storage import DataNode, DataNodeRegistry


@dataclass
class PacketFault:
    fail_before_node: Optional[str] = None
    fail_after_node: Optional[str] = None


class HdfsCluster:
    def __init__(
        self,
        limits: Optional[MemoryLimits] = None,
        clock: Optional[Clock] = None,
        data_nodes: Optional[DataNodeRegistry] = None,
        nn_id: str = "nn-primary",
    ) -> None:
        self.limits = limits or MemoryLimits()
        self.clock = clock or VirtualClock()
        self.inventory = self.limits.build_inventory()
        self.nn = NameNode(self.clock, self.limits, self.inventory, nn_id=nn_id)
        if data_nodes is None:
            data_nodes = DataNodeRegistry(
                [DataNode("dn-1"), DataNode("dn-2"), DataNode("dn-3")]
            )
        self.data_nodes = data_nodes
        self.pipelines = PipelineManager(self.inventory)
        self.counters: Counter[str] = Counter()
        self.violations: List[Violation] = []
        self._event_sequence = 0
        self._ack_sequence = 0
        self._packet_sequence = 0
        self._lock = threading.RLock()

    def now_ms(self) -> float:
        return self.clock.now_ms()

    def advance(self, milliseconds: float) -> None:
        self.clock.advance(milliseconds)

    def emit(
        self,
        kind: str,
        code: str,
        component: str,
        message: str,
        **details: Any,
    ) -> AuditEvent:
        self._event_sequence += 1
        event = AuditEvent(
            sequence=self._event_sequence,
            time_ms=self.now_ms(),
            kind=kind,
            code=code,
            component=component,
            message=message,
            details=details,
        )
        self.inventory.events.append(event)
        return event

    def add_violation(self, code: str, message: str, component: str = "cluster",
                       **details: Any) -> Violation:
        violation = Violation(
            code=code,
            message=message,
            time_ms=self.now_ms(),
            component=component,
            details=details,
        )
        self.violations.append(violation)
        self.counters[f"violation:{code}"] += 1
        return violation

    def next_packet_id(self, prefix: str = "pkt") -> str:
        self._packet_sequence += 1
        return f"{prefix}-{self._packet_sequence:06d}"

    def create_writer(self, path: str, client_id: str,
                      lease_ttl_ms: int = 30_000):
        from .client import HdfsClient

        inode, lease = self.nn.create_file(path, client_id, lease_ttl_ms)
        client = HdfsClient(self, inode, lease, client_id)
        client.block = self.nn.allocate_block(inode)
        self.emit("file-created", "FILE_CREATED", "namenode",
                  f"created {path} for {client_id}", path=path,
                  lease_id=lease.lease_id, generation_stamp=client.block.generation_stamp)
        return client

    def reopen_writer(self, path: str, client_id: str,
                      lease_ttl_ms: int = 30_000, allow_expired: bool = False):
        from .client import HdfsClient

        inode, lease = self.nn.reopen_file(
            path, client_id, lease_ttl_ms, allow_expired=allow_expired
        )
        client = HdfsClient(self, inode, lease, client_id)
        if inode.block_ids:
            client.block = self.nn.get_block(inode.block_ids[-1])
        return client

    def create_pipeline(self, client, node_ids: Optional[List[str]] = None):
        if client.block is None:
            client.block = self.nn.allocate_block(client.inode)
        if node_ids is None:
            node_ids = [node.dn_id for node in self.data_nodes.values()]
        if len(node_ids) > self.limits.max_pipeline_nodes:
            from .errors import CapacityExceeded

            raise CapacityExceeded("pipeline node count exceeds limit", details={
                "nodes": len(node_ids), "max": self.limits.max_pipeline_nodes
            })
        lease = self.nn.authorize_lease(client.lease_id, client.lease_epoch)
        pipeline = self.pipelines.create(
            client.block, lease, node_ids, self.now_ms()
        )
        for dn_id in node_ids:
            self.data_nodes.get(dn_id).open_replica(
                client.block.block_id, client.block.generation_stamp
            )
        client.current_pipeline = pipeline
        self.emit("pipeline-created", "PIPELINE_CREATED", "pipeline",
                  f"pipeline {pipeline.pipeline_id} bound to "
                  f"{client.block.block_id}@{client.block.generation_stamp}",
                  pipeline_id=pipeline.pipeline_id,
                  generation_stamp=pipeline.generation_stamp,
                  lease_epoch=pipeline.lease_epoch,
                  nodes=node_ids)
        return pipeline

    def _break_pipeline(self, pipeline, reason: str, **details: Any) -> None:
        pipeline.state = PipelineState.BROKEN
        pipeline.broken_ms = self.now_ms()
        self.pipelines.save(pipeline)
        self.counters["pipeline_breaks"] += 1
        self.emit("pipeline-broken", PipelineBroken.code, "pipeline",
                  f"pipeline {pipeline.pipeline_id} broken: {reason}",
                  pipeline_id=pipeline.pipeline_id, block_id=pipeline.block_id,
                  reason=reason, **details)

    def _dispatch_packet(self, packet: Packet, fault: Optional[PacketFault]) -> Ack:
        pipeline = self.pipelines.require_active(packet.pipeline_id, packet.pipeline_epoch)
        if pipeline.state == PipelineState.BROKEN:
            raise PipelineBroken(
                "pipeline is already broken",
                details={"pipeline_id": pipeline.pipeline_id},
            )
        if packet.block_id != pipeline.block_id:
            from .errors import GenerationFenced

            raise GenerationFenced("packet block differs from pipeline block")
        if packet.generation_stamp != pipeline.generation_stamp:
            from .errors import GenerationFenced

            raise GenerationFenced(
                "packet generation differs from pipeline generation",
                details={
                    "packet": packet.generation_stamp,
                    "pipeline": pipeline.generation_stamp,
                },
            )
        block = self.nn.get_block(packet.block_id)
        if block.generation_stamp != packet.generation_stamp:
            from .errors import GenerationFenced

            raise GenerationFenced(
                "packet generation is not the active block generation",
                details={
                    "packet": packet.generation_stamp,
                    "active": block.generation_stamp,
                    "block_state": block.state.value,
                },
            )
        if block.state == BlockState.UNDER_RECOVERY:
            from .errors import LeaseRecoveryInProgress

            raise LeaseRecoveryInProgress("block is under recovery")
        if block.state == BlockState.FAILED:
            from .errors import RecoveryFailed

            raise RecoveryFailed("block is failed")
        if not self.nn.generations.is_active(packet.block_id, packet.generation_stamp):
            from .errors import GenerationFenced

            raise GenerationFenced("generation stamp is no longer active")
        lease = self.nn.authorize_lease(
            packet.lease_id, packet.lease_epoch, packet.created_ms or self.now_ms()
        )
        if lease.lease_id != pipeline.lease_id:
            from .errors import LeaseFenced

            raise LeaseFenced("packet lease does not match pipeline lease")

        for dn_id in pipeline.node_ids:
            if fault is not None and fault.fail_before_node == dn_id:
                self._break_pipeline(
                    pipeline,
                    f"injected failure before {dn_id}",
                    failed_node=dn_id,
                    packet_id=packet.packet_id,
                    seq=packet.seq,
                )
                raise PipelineBroken(
                    f"pipeline interrupted before {dn_id}",
                    details={"failed_node": dn_id, "packet_id": packet.packet_id},
                )
            node = self.data_nodes.get(dn_id)
            node.receive(packet)
            if fault is not None and fault.fail_after_node == dn_id:
                self._break_pipeline(
                    pipeline,
                    f"injected failure after {dn_id}",
                    failed_node=dn_id,
                    packet_id=packet.packet_id,
                    seq=packet.seq,
                )
                raise PipelineBroken(
                    f"pipeline interrupted after {dn_id}",
                    details={"failed_node": dn_id, "packet_id": packet.packet_id},
                )

        if packet.kind == "DATA":
            pipeline.accepted_sequences.add(packet.seq)
            pipeline.last_ack_seq = max(pipeline.last_ack_seq, packet.seq)
            pipeline.contiguous_ack_offset = packet.offset + len(packet.data)
        self.pipelines.save(pipeline)
        self._ack_sequence += 1
        ack = Ack(
            ack_id=f"ack-{self._ack_sequence:06d}",
            packet_id=packet.packet_id,
            seq=packet.seq,
            block_id=packet.block_id,
            generation_stamp=packet.generation_stamp,
            pipeline_id=packet.pipeline_id,
            pipeline_epoch=packet.pipeline_epoch,
            lease_id=packet.lease_id,
            lease_epoch=packet.lease_epoch,
            offset=packet.offset + (len(packet.data) if packet.kind == "DATA" else 0),
            status="OK",
            checksum=packet.checksum,
            received_ms=self.now_ms(),
        )
        self.counters["acks_generated"] += 1
        self.emit("packet-ack", "PACKET_ACKED", "pipeline",
                  f"ack seq={packet.seq} offset={ack.offset}",
                  ack_id=ack.ack_id, seq=packet.seq, offset=ack.offset,
                  generation_stamp=packet.generation_stamp,
                  pipeline_id=packet.pipeline_id)
        return ack

    def submit_packet(self, packet: Packet, fault: Optional[PacketFault] = None) -> Ack:
        with self._lock:
            self.inventory.packets.put(packet.packet_id, packet)
            try:
                ack = self._dispatch_packet(packet, fault)
            except PipelineBroken:
                raise
            except HdfsRecoveryError as exc:
                self.inventory.packets.pop(packet.packet_id)
                self.record_rejection(exc)
                raise
            except Exception:
                self.inventory.packets.pop(packet.packet_id)
                raise
            self.inventory.packets.pop(packet.packet_id)
            return ack

    def record_rejection(self, exc: Exception, component: str = "gate") -> None:
        code = getattr(exc, "code", type(exc).__name__)
        self.counters[f"rejected:{code}"] += 1
        details = getattr(exc, "details", {}) or {}
        self.emit("rejection", code, component, str(exc), **details)

    def reject_stale_ack(self, ack: Ack, reason: str) -> None:
        ack.status = "STALE"
        self.counters["stale_acks_rejected"] += 1
        self.emit("stale-ack-rejected", "STALE_ACK_FENCED", "client", reason,
                  ack_id=ack.ack_id, seq=ack.seq, pipeline_id=ack.pipeline_id,
                  generation_stamp=ack.generation_stamp, lease_epoch=ack.lease_epoch)

    def release_block_packets(self, block_id: str) -> int:
        released = 0
        for packet_id, packet in list(self.inventory.packets.items()):
            if packet.block_id == block_id:
                self.inventory.packets.pop(packet_id)
                released += 1
        return released

    def commit_close(self, client, expected_length: int) -> Dict[str, Any]:
        with self._lock:
            block_id = client.block.block_id
            self.nn.authorize_lease(client.lease_id, client.lease_epoch)
            block = self.nn.get_block(block_id)
            checksums = []
            replica_lengths = []
            for dn in self.data_nodes.values():
                replica = dn.replicas.get(block_id)
                if replica is None:
                    continue
                if replica.generation_stamp != block.generation_stamp:
                    raise BlockCommitError(
                        "replica generation differs from committed block generation",
                        details={"dn_id": dn.dn_id},
                    )
                if replica.length != expected_length:
                    raise BlockCommitError(
                        "replica length does not match close length",
                        details={"dn_id": dn.dn_id, "length": replica.length,
                                 "expected": expected_length},
                    )
                checksums.append(replica.checksum())
                replica_lengths.append(replica.length)
            if len(checksums) < self.limits.min_recovery_replicas:
                raise BlockCommitError(
                    "not enough replicas for close commit",
                    details={"replicas": len(checksums),
                             "required": self.limits.min_recovery_replicas},
                )
            if any(checksum != checksums[0] for checksum in checksums):
                raise BlockCommitError("replica checksums disagree at close")
            inode = self.nn.complete_block_close(
                client.path,
                client.lease_id,
                client.lease_epoch,
                block_id,
                expected_length,
                checksums[0],
            )
            if client.current_pipeline is not None:
                self.pipelines.close(client.current_pipeline, self.now_ms())
                client.current_pipeline.state = PipelineState.CLOSED
            client.closed = True
            self.emit("file-closed", "FILE_CLOSED", "namenode",
                      f"closed {client.path} length={expected_length}",
                      path=client.path, block_id=block_id,
                      generation_stamp=block.generation_stamp,
                      checksum=checksums[0], replicas=len(checksums))
            return {"inode": inode.to_dict(), "checksum": checksums[0],
                    "replica_lengths": replica_lengths}

    def read_path(self, path: str) -> bytes:
        inode = self.nn.files.require(path)
        chunks: List[bytes] = []
        for block_id in inode.block_ids:
            block = self.nn.get_block(block_id)
            candidates: List[bytes] = []
            for dn in self.data_nodes.values():
                replica = dn.replicas.get(block_id)
                if replica is None or replica.generation_stamp != block.generation_stamp:
                    continue
                data = replica.read()
                if len(data) != block.length:
                    raise MetadataLengthMismatch(
                        "replica length differs from NameNode block length",
                        details={"block_id": block_id, "metadata_length": block.length,
                                 "replica_length": len(data), "dn_id": dn.dn_id},
                    )
                if sha256_hex(data) != block.checksum:
                    raise ReadVerificationError(
                        "block checksum verification failed",
                        details={"block_id": block_id, "dn_id": dn.dn_id},
                    )
                candidates.append(data)
            if not candidates:
                raise ReadVerificationError(f"no readable replica for {block_id}")
            if any(data != candidates[0] for data in candidates[1:]):
                raise ReadVerificationError("readable replicas diverge")
            chunks.append(candidates[0])
        if inode.length != sum(self.nn.get_block(bid).length for bid in inode.block_ids):
            raise MetadataLengthMismatch("file metadata length does not match blocks")
        return b"".join(chunks)

    def check_invariants(self) -> List[Dict[str, Any]]:
        issues: List[Dict[str, Any]] = []
        for path, inode in self.nn.files.items():
            block_sum = sum(self.nn.get_block(bid).length for bid in inode.block_ids)
            if block_sum != inode.length:
                issues.append({"code": "METADATA_LENGTH_MISMATCH", "path": path,
                               "file_length": inode.length, "block_sum": block_sum})
            active_leases = []
            if inode.lease_id:
                lease = self.inventory.leases.get(inode.lease_id)
                if lease is not None and lease.state.value == "ACTIVE":
                    active_leases.append(lease.lease_id)
            if len(active_leases) > 1:
                issues.append({"code": "DUPLICATE_LEASE_OWNER", "path": path,
                               "leases": active_leases})
        active_generations = {}
        for block_id, block in self.nn.blocks.items():
            current = self.nn.generations.current.get(block_id)
            if block.state != BlockState.FAILED and current is not None:
                if block.state == BlockState.COMPLETE and block.generation_stamp != current:
                    issues.append({"code": "STALE_COMPLETE_GENERATION",
                                   "block_id": block_id,
                                   "block_generation": block.generation_stamp,
                                   "active_generation": current})
                active_generations[block_id] = block.generation_stamp
            if block.state == BlockState.COMPLETE:
                readable = 0
                for dn in self.data_nodes.values():
                    replica = dn.replicas.get(block_id)
                    if replica is None:
                        continue
                    if replica.length != block.length or replica.checksum() != block.checksum:
                        issues.append({"code": "COMPLETE_BLOCK_REPLICA_DIVERGED",
                                       "block_id": block_id, "dn_id": dn.dn_id})
                    if replica.generation_stamp == block.generation_stamp:
                        readable += 1
                if readable < self.limits.min_recovery_replicas:
                    issues.append({"code": "COMPLETE_BLOCK_NOT_DURABLE",
                                   "block_id": block_id, "readable": readable})
        for pipeline_id, pipeline in self.inventory.pipelines.items():
            block = self.nn.blocks.get(pipeline.block_id)
            if block is None:
                continue
            if pipeline.state == PipelineState.ACTIVE:
                if pipeline.generation_stamp != block.generation_stamp:
                    issues.append({
                        "code": "PIPELINE_GENERATION_DRIFT",
                        "pipeline_id": pipeline_id,
                        "pipeline_generation": pipeline.generation_stamp,
                        "block_generation": block.generation_stamp,
                    })
                if block.state in (BlockState.COMPLETE, BlockState.FAILED,
                                   BlockState.UNDER_RECOVERY):
                    issues.append({
                        "code": "ACTIVE_PIPELINE_FOR_TERMINAL_BLOCK",
                        "pipeline_id": pipeline_id,
                        "block_id": block.block_id,
                        "block_state": block.state.value,
                    })
        for stats in self.inventory.snapshots().values():
            if stats["current_items"] > stats["max_items"]:
                issues.append({"code": "MEMORY_LIMIT_EXCEEDED", "resource": stats})
            if "current_bytes" in stats and stats["current_bytes"] > stats["max_bytes"]:
                issues.append({"code": "MEMORY_LIMIT_EXCEEDED", "resource": stats})
        return issues

    def resource_stats(self) -> Dict[str, Any]:
        return {
            "limits": self.limits.to_dict(),
            "inventory": self.inventory.snapshots(),
            "namenode": {
                "nn_id": self.nn.nn_id,
                "nn_epoch": self.nn.nn_epoch,
                "files": self.nn.files.stats(),
                "blocks": self.nn.blocks.stats(),
            },
            "datanodes": self.data_nodes.stats(),
            "counters": dict(self.counters),
            "event_count": len(self.inventory.events),
        }
