"""Client-side write session with generation, lease and pipeline fencing."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .errors import PipelineFenced
from .models import (
    Ack,
    FileINode,
    Lease,
    Packet,
    PacketKind,
    RecoveryRecord,
    WriteResult,
)


class HdfsClient:
    def __init__(
        self,
        cluster: Any,
        inode: FileINode,
        lease: Lease,
        client_id: str,
    ) -> None:
        self.cluster = cluster
        self.inode = inode
        self.path = inode.path
        self.client_id = client_id
        self.lease_id = lease.lease_id
        self.lease_epoch = lease.epoch
        self.block = None
        self.current_pipeline = None
        self.acked_offset = 0
        self.acked_seq = -1
        self.rejected_stale_acks = 0
        self.recovery_ids: List[str] = []
        self.closed = False
        self.started_ms = cluster.now_ms()

    def build_packet(
        self,
        seq: int,
        data: bytes,
        offset: int,
        kind: str = PacketKind.DATA.value,
        packet_id: Optional[str] = None,
    ) -> Packet:
        if self.current_pipeline is None or self.block is None:
            raise PipelineFenced("client has no active pipeline or block")
        return Packet(
            packet_id=packet_id or self.cluster.next_packet_id(f"{self.client_id}-seq{seq}"),
            seq=seq,
            block_id=self.block.block_id,
            generation_stamp=self.block.generation_stamp,
            pipeline_id=self.current_pipeline.pipeline_id,
            pipeline_epoch=self.current_pipeline.epoch,
            lease_id=self.lease_id,
            lease_epoch=self.lease_epoch,
            offset=offset,
            data=data if kind == PacketKind.DATA.value else b"",
            kind=kind,
            created_ms=self.cluster.now_ms(),
        )

    def send_data(
        self,
        seq: int,
        data: bytes,
        offset: Optional[int] = None,
        fault: Optional[Any] = None,
        packet_id: Optional[str] = None,
    ) -> Ack:
        if offset is None:
            offset = self.acked_offset if seq > self.acked_seq else seq * len(data)
        packet = self.build_packet(seq, data, offset, packet_id=packet_id)
        ack = self.cluster.submit_packet(packet, fault=fault)
        accepted = self.handle_ack(ack)
        if not accepted:
            raise PipelineFenced("server ack did not match current write context")
        return ack

    def handle_ack(self, ack: Ack) -> bool:
        pipeline = self.current_pipeline
        current_generation = self.block.generation_stamp if self.block else -1
        valid = (
            pipeline is not None
            and self.block is not None
            and ack.status == "OK"
            and ack.block_id == self.block.block_id
            and ack.generation_stamp == current_generation
            and ack.pipeline_id == pipeline.pipeline_id
            and ack.pipeline_epoch == pipeline.epoch
            and ack.lease_id == self.lease_id
            and ack.lease_epoch == self.lease_epoch
        )
        if not valid:
            self.rejected_stale_acks += 1
            self.cluster.reject_stale_ack(
                ack, "ack identity/generation/lease does not match current session"
            )
            return False
        if ack.seq > self.acked_seq:
            self.acked_seq = ack.seq
        self.acked_offset = ack.offset
        pipeline.last_ack_seq = max(pipeline.last_ack_seq, ack.seq)
        pipeline.contiguous_ack_offset = ack.offset
        return True

    def adopt_recovery(self, recovery: RecoveryRecord) -> None:
        self.recovery_ids.append(recovery.recovery_id)
        self.lease_epoch = recovery.new_lease_epoch
        if self.block is not None:
            self.block = self.cluster.nn.get_block(self.block.block_id)
        self.acked_offset = recovery.decision_length or 0
        self.acked_seq = -1
        self.current_pipeline = None

    def create_new_pipeline(self, node_ids: Optional[List[str]] = None):
        return self.cluster.create_pipeline(self, node_ids)

    def close_write(self, expected_length: int) -> Dict[str, Any]:
        close_packet = self.build_packet(
            seq=self.acked_seq + 1,
            data=b"",
            offset=expected_length,
            kind=PacketKind.CLOSE.value,
            packet_id=self.cluster.next_packet_id(f"{self.client_id}-close"),
        )
        ack = self.cluster.submit_packet(close_packet)
        if not self.handle_ack(ack):
            raise PipelineFenced("close ack was stale")
        result = self.cluster.commit_close(self, expected_length)
        self.closed = True
        return result

    def result(self, success: bool, bytes_written: int,
                error_code: str = "", message: str = "") -> WriteResult:
        return WriteResult(
            path=self.path,
            success=success,
            bytes_written=bytes_written,
            block_ids=list(self.inode.block_ids),
            generation_stamps={
                block_id: self.cluster.nn.get_block(block_id).generation_stamp
                for block_id in self.inode.block_ids
            },
            acknowledged_offset=self.acked_offset,
            recovery_ids=list(self.recovery_ids),
            rejected_events=self.rejected_stale_acks,
            duration_ms=self.cluster.now_ms() - self.started_ms,
            error_code=error_code,
            message=message,
        )
