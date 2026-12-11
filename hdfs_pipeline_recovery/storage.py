"""DataNode replica storage and bounded local block accounting."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Optional

from .bounded import CapacityExceeded
from .errors import ChecksumMismatch, GenerationFenced, PacketOrderError
from .models import Packet, ReplicaEvidence, sha256_hex


@dataclass
class ReplicaData:
    block_id: str
    dn_id: str
    generation_stamp: int
    buffer: bytearray = field(default_factory=bytearray)
    state: str = "REPLICA"

    @property
    def length(self) -> int:
        return len(self.buffer)

    def checksum(self) -> str:
        return sha256_hex(bytes(self.buffer))

    def append_packet(self, packet: Packet) -> int:
        if packet.generation_stamp != self.generation_stamp:
            raise GenerationFenced(
                "packet generation does not match replica generation",
                details={
                    "block_id": self.block_id,
                    "dn_id": self.dn_id,
                    "packet_generation_stamp": packet.generation_stamp,
                    "replica_generation_stamp": self.generation_stamp,
                    "packet_id": packet.packet_id,
                },
            )
        if packet.offset != len(self.buffer):
            raise PacketOrderError(
                "packet offset is not contiguous with replica length",
                details={
                    "block_id": self.block_id,
                    "dn_id": self.dn_id,
                    "packet_offset": packet.offset,
                    "replica_length": len(self.buffer),
                    "packet_id": packet.packet_id,
                },
            )
        if packet.kind == "DATA":
            actual_checksum = sha256_hex(packet.data)
            if packet.checksum and packet.checksum != actual_checksum:
                raise ChecksumMismatch(
                    "packet checksum mismatch",
                    details={"packet_id": packet.packet_id, "block_id": self.block_id},
                )
            self.buffer.extend(packet.data)
        return len(self.buffer)

    def truncate(self, length: int) -> None:
        if length < 0 or length > len(self.buffer):
            raise ValueError("invalid replica truncation length")
        del self.buffer[length:]

    def adopt_recovery(self, new_generation_stamp: int, recovery_length: int) -> None:
        self.truncate(recovery_length)
        self.generation_stamp = new_generation_stamp

    def read(self, offset: int = 0, length: Optional[int] = None) -> bytes:
        end = len(self.buffer) if length is None else offset + length
        return bytes(self.buffer[offset:end])

    def evidence(self, reported_ms: float = 0.0, healthy: bool = True) -> ReplicaEvidence:
        return ReplicaEvidence(
            dn_id=self.dn_id,
            block_id=self.block_id,
            generation_stamp=self.generation_stamp,
            length=len(self.buffer),
            checksum=self.checksum(),
            healthy=healthy,
            reported_ms=reported_ms,
        )


class DataNode:
    def __init__(
        self,
        dn_id: str,
        address: Optional[str] = None,
        healthy: bool = True,
        max_replica_bytes: int = 256 * 1024 * 1024,
    ):
        self.dn_id = dn_id
        self.address = address or f"{dn_id}:9866"
        self.healthy = healthy
        self.max_replica_bytes = max_replica_bytes
        self.replicas: Dict[str, ReplicaData] = {}
        self.bytes_used = 0
        self.packets_received = 0
        self.rejected_packets = 0

    def open_replica(self, block_id: str, generation_stamp: int) -> ReplicaData:
        replica = self.replicas.get(block_id)
        if replica is None:
            replica = ReplicaData(block_id=block_id, dn_id=self.dn_id,
                                  generation_stamp=generation_stamp)
            self.replicas[block_id] = replica
        return replica

    def receive(self, packet: Packet) -> int:
        if not self.healthy:
            raise ConnectionError(f"DataNode {self.dn_id} is unavailable")
        replica = self.replicas.get(packet.block_id)
        if replica is None:
            raise KeyError(f"DataNode {self.dn_id} has no replica for {packet.block_id}")
        if packet.kind == "DATA" and self.bytes_used + len(packet.data) > self.max_replica_bytes:
            raise CapacityExceeded(
                f"DataNode {self.dn_id} replica byte budget exceeded",
                details={
                    "dn_id": self.dn_id,
                    "bytes_used": self.bytes_used,
                    "requested": len(packet.data),
                    "max_replica_bytes": self.max_replica_bytes,
                },
            )
        new_length = replica.append_packet(packet)
        if packet.kind == "DATA":
            self.bytes_used += len(packet.data)
        self.packets_received += 1
        return new_length

    def fail(self) -> None:
        self.healthy = False

    def recover(self) -> None:
        self.healthy = True

    def evidence(self, block_id: str, now_ms: float = 0.0) -> ReplicaEvidence:
        replica = self.replicas[block_id]
        return replica.evidence(reported_ms=now_ms, healthy=self.healthy)

    def read_block(self, block_id: str) -> bytes:
        return self.replicas[block_id].read()


class DataNodeRegistry:
    def __init__(self, nodes: Optional[list[DataNode]] = None):
        self.nodes: Dict[str, DataNode] = {}
        for node in nodes or []:
            self.add(node)

    def add(self, node: DataNode) -> DataNode:
        self.nodes[node.dn_id] = node
        return node

    def get(self, dn_id: str) -> DataNode:
        return self.nodes[dn_id]

    def values(self):
        return self.nodes.values()

    def evidence_for_block(self, block_id: str, now_ms: float = 0.0):
        return [node.evidence(block_id, now_ms) for node in self.nodes
                if block_id in node.replicas]

    def read_block(self, block_id: str) -> bytes:
        for node in self.nodes.values():
            if block_id in node.replicas:
                return node.read_block(block_id)
        raise KeyError(f"no replica for block {block_id}")

    def stats(self):
        return [
            {
                "dn_id": node.dn_id,
                "healthy": node.healthy,
                "bytes_used": node.bytes_used,
                "max_replica_bytes": node.max_replica_bytes,
                "packets_received": node.packets_received,
                "rejected_packets": node.rejected_packets,
                "replica_count": len(node.replicas),
            }
            for node in self.nodes.values()
        ]
