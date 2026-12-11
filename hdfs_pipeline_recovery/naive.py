"""Negative control: a deliberately weak HDFS write/recovery model.

This module is not the repaired implementation. It reproduces the race in the
prompt by omitting generation/pipeline/lease fencing and by trusting stale
acks and client-reported close lengths.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List

from .errors import ViolationCode
from .models import sha256_hex
from .scenario import deterministic_chunks


@dataclass
class NaiveReplica:
    dn_id: str
    generation_stamp: int
    buffer: bytearray = field(default_factory=bytearray)

    @property
    def length(self) -> int:
        return len(self.buffer)

    def append(self, data: bytes) -> None:
        self.buffer.extend(data)

    def truncate(self, length: int) -> None:
        del self.buffer[length:]

    def overwrite_prefix(self, data: bytes) -> None:
        if len(data) > len(self.buffer):
            self.buffer.extend(data[len(self.buffer):])
        self.buffer[0:len(data)] = data

    def checksum(self) -> str:
        return sha256_hex(bytes(self.buffer))


@dataclass
class NaiveDataNode:
    dn_id: str
    replicas: Dict[str, NaiveReplica] = field(default_factory=dict)

    def open_block(self, block_id: str, generation_stamp: int) -> NaiveReplica:
        replica = self.replicas.get(block_id)
        if replica is None:
            replica = NaiveReplica(self.dn_id, generation_stamp)
            self.replicas[block_id] = replica
        return replica

    def append_block(self, block_id: str, data: bytes) -> None:
        self.replicas[block_id].append(data)

    def truncate_block(self, block_id: str, length: int) -> None:
        self.replicas[block_id].truncate(length)

    def overwrite_prefix(self, block_id: str, data: bytes) -> None:
        self.replicas[block_id].overwrite_prefix(data)

    def length(self, block_id: str) -> int:
        return self.replicas[block_id].length


@dataclass
class NaiveIncidentReport:
    reproduced: bool
    violations: List[Dict[str, Any]]
    metadata_length: int
    replica_lengths: Dict[str, int]
    client_success: bool
    second_owner: str
    overwrite_payload_length: int
    final_sha256: str
    original_prefix_preserved: bool

    def codes(self) -> List[str]:
        return [item["code"] for item in self.violations]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "reproduced": self.reproduced,
            "violations": self.violations,
            "codes": self.codes(),
            "metadata_length": self.metadata_length,
            "replica_lengths": self.replica_lengths,
            "client_success": self.client_success,
            "second_owner": self.second_owner,
            "overwrite_payload_length": self.overwrite_payload_length,
            "final_sha256": self.final_sha256,
            "original_prefix_preserved": self.original_prefix_preserved,
        }


def run_unsafe_canonical(seed: int = 20261212) -> NaiveIncidentReport:
    packet_count = 9
    packet_size = 256
    acked_count = 7
    chunks = deterministic_chunks(packet_count, packet_size, seed)
    expected = b"".join(chunks)
    confirmed_offset = acked_count * packet_size
    total_length = len(expected)
    block_id = "blk-unsafe-0001"
    old_generation = 1001

    nodes = {
        "dn-1": NaiveDataNode("dn-1"),
        "dn-2": NaiveDataNode("dn-2"),
        "dn-3": NaiveDataNode("dn-3"),
    }
    for node in nodes.values():
        node.open_block(block_id, old_generation)

    violations: List[Dict[str, Any]] = []

    def add(code: str, message: str, **details: Any) -> None:
        violations.append({"code": code, "message": message, "details": details})

    lease_owner = "client-a"
    metadata_length = 0
    client_success = False

    for seq in range(acked_count):
        for node in nodes.values():
            node.append_block(block_id, chunks[seq])
        metadata_length = (seq + 1) * packet_size

    nodes["dn-1"].append_block(block_id, chunks[acked_count])

    pre_recovery_lengths = {node_id: node.length(block_id) for node_id, node in nodes.items()}
    recovery_length = min(pre_recovery_lengths.values())
    for node in nodes.values():
        node.truncate_block(block_id, recovery_length)

    recovered_generation = old_generation
    add(
        ViolationCode.OLD_GENERATION_REUSED,
        "naive recovery kept the old generation stamp and the replacement pipeline reused it",
        block_id=block_id,
        generation_stamp=recovered_generation,
        recovery_length=recovery_length,
    )

    late_seq = acked_count
    for node in nodes.values():
        node.append_block(block_id, chunks[late_seq])
    add(
        ViolationCode.STALE_PACKET_APPENDED,
        "a late packet from the old pipeline was appended to the recovered block",
        packet_seq=late_seq,
        packet_offset=recovery_length,
        appended_length=nodes["dn-1"].length(block_id),
        pipeline_id="pipe-old",
        generation_stamp=old_generation,
    )

    stale_ack_claimed_length = total_length
    client_success = True
    metadata_length = stale_ack_claimed_length
    add(
        ViolationCode.STALE_ACK_ACCEPTED,
        "the client accepted an old pipeline ack/close without validating pipeline epoch or GS",
        pipeline_id="pipe-old",
        claimed_length=stale_ack_claimed_length,
    )
    add(
        ViolationCode.PARTIAL_BLOCK_SUCCESS,
        "the client reported success although the recovered replicas are shorter than the write",
        claimed_length=stale_ack_claimed_length,
        actual_length=nodes["dn-1"].length(block_id),
    )
    add(
        ViolationCode.METADATA_LENGTH_MISMATCH,
        "NameNode metadata length was updated from the stale claim instead of replica recovery",
        metadata_length=metadata_length,
        replica_lengths={node_id: node.length(block_id) for node_id, node in nodes.items()},
    )

    second_owner = "client-b"
    lease_owner = second_owner
    add(
        ViolationCode.DUPLICATE_LEASE_OWNER,
        "the second holder was granted the same file without fencing the previous lease epoch",
        previous_owner="client-a",
        current_owner=second_owner,
        path="/unsafe/hdfs-write.dat",
    )

    overwrite_payload = b"SECOND-HOLDER-OVERWRITE-" * 20
    for node in nodes.values():
        node.overwrite_prefix(block_id, overwrite_payload)
    final_bytes = bytes(nodes["dn-1"].replicas[block_id].buffer)
    original_prefix_preserved = final_bytes[: len(expected)] == expected
    add(
        ViolationCode.CONFIRMED_DATA_OVERWRITTEN,
        "the second lease holder wrote at offset zero and overwrote confirmed bytes",
        overwrite_length=len(overwrite_payload),
        first_bytes=final_bytes[:32].hex(),
    )

    required_codes = {
        ViolationCode.OLD_GENERATION_REUSED,
        ViolationCode.STALE_PACKET_APPENDED,
        ViolationCode.STALE_ACK_ACCEPTED,
        ViolationCode.PARTIAL_BLOCK_SUCCESS,
        ViolationCode.METADATA_LENGTH_MISMATCH,
        ViolationCode.DUPLICATE_LEASE_OWNER,
        ViolationCode.CONFIRMED_DATA_OVERWRITTEN,
    }
    reproduced = required_codes.issubset({item["code"] for item in violations})
    return NaiveIncidentReport(
        reproduced=reproduced,
        violations=violations,
        metadata_length=metadata_length,
        replica_lengths={node_id: node.length(block_id) for node_id, node in nodes.items()},
        client_success=client_success,
        second_owner=second_owner,
        overwrite_payload_length=len(overwrite_payload),
        final_sha256=sha256_hex(final_bytes),
        original_prefix_preserved=original_prefix_preserved,
    )
