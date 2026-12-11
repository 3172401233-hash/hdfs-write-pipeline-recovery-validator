"""NameNode-side authority for generations, leases, files and block metadata."""

from __future__ import annotations

import threading
from typing import Dict, List, Optional

from .bounded import BoundedMap, MemoryLimits, ResourceInventory
from .errors import (
    LeaseAlreadyHeld,
    LeaseFenced,
    LeaseExpired,
    LeaseRecoveryInProgress,
    RecoveryTimeout,
    StaleNameNodeEpoch,
)
from .models import (
    BlockRecord,
    BlockState,
    Clock,
    FileINode,
    FileState,
    Lease,
    LeaseState,
    RecoveryRecord,
    RecoveryState,
)


class GenerationAllocator:
    def __init__(self, initial_generation: int = 1000) -> None:
        self.initial_generation = initial_generation
        self.current: Dict[str, int] = {}
        self.history: Dict[str, List[int]] = {}

    def initial(self, block_id: str) -> int:
        if block_id not in self.current:
            generation = self.initial_generation + len(self.current) + 1
            self.current[block_id] = generation
            self.history[block_id] = [generation]
        return self.current[block_id]

    def mint(self, block_id: str) -> int:
        old = self.current.get(block_id)
        if old is None:
            return self.initial(block_id)
        new_generation = old + 1
        self.current[block_id] = new_generation
        self.history.setdefault(block_id, []).append(new_generation)
        return new_generation

    def active(self, block_id: str) -> int:
        return self.current[block_id]

    def is_active(self, block_id: str, generation_stamp: int) -> bool:
        return self.current.get(block_id) == generation_stamp


class NameNode:
    def __init__(
        self,
        clock: Clock,
        limits: MemoryLimits,
        inventory: ResourceInventory,
        nn_id: str = "nn-primary",
    ) -> None:
        self.clock = clock
        self.limits = limits
        self.inventory = inventory
        self.nn_id = nn_id
        self.nn_epoch = 1
        self.generations = GenerationAllocator()
        self.files = BoundedMap("files", 1024, max_bytes=32 * 1024 * 1024)
        self.blocks = BoundedMap("blocks", 4096, max_bytes=64 * 1024 * 1024)
        self.recoveries: Dict[str, RecoveryRecord] = {}
        self.recovery_by_block: Dict[str, str] = {}
        self._file_sequence = 0
        self._block_sequence = 0
        self._lease_sequence = 0
        self._recovery_sequence = 0
        self._lock = threading.RLock()

    def now_ms(self) -> float:
        return self.clock.now_ms()

    def failover(self, nn_id: Optional[str] = None) -> int:
        with self._lock:
            self.nn_epoch += 1
            if nn_id:
                self.nn_id = nn_id
            return self.nn_epoch

    def check_nn_epoch(self, nn_epoch: int) -> None:
        if nn_epoch != self.nn_epoch:
            raise StaleNameNodeEpoch(
                "stale NameNode coordinator epoch",
                details={
                    "provided": nn_epoch,
                    "current": self.nn_epoch,
                    "active_nn": self.nn_id,
                },
            )

    def create_file(
        self,
        path: str,
        client_id: str,
        lease_ttl_ms: int = 30_000,
        now_ms: Optional[float] = None,
    ) -> tuple[FileINode, Lease]:
        with self._lock:
            now = self.now_ms() if now_ms is None else now_ms
            if path in self.files:
                raise LeaseAlreadyHeld(f"file already exists: {path}")
            self._file_sequence += 1
            file_id = f"file-{self._file_sequence:04d}"
            self._lease_sequence += 1
            lease_id = f"lease-{self._lease_sequence:04d}"
            lease = Lease(
                lease_id=lease_id,
                path=path,
                client_id=client_id,
                epoch=1,
                state=LeaseState.ACTIVE,
                created_ms=now,
                expires_ms=now + lease_ttl_ms,
                renewed_ms=now,
            )
            inode = FileINode(
                path=path,
                file_id=file_id,
                state=FileState.OPEN,
                lease_id=lease_id,
                created_ms=now,
                updated_ms=now,
            )
            self.inventory.leases.put(lease_id, lease)
            self.files.put(path, inode)
            return inode, lease

    def reopen_file(
        self,
        path: str,
        client_id: str,
        lease_ttl_ms: int = 30_000,
        now_ms: Optional[float] = None,
        allow_expired: bool = False,
    ) -> tuple[FileINode, Lease]:
        with self._lock:
            now = self.now_ms() if now_ms is None else now_ms
            inode = self.files.require(path)
            current = self.inventory.leases.get(inode.lease_id) if inode.lease_id else None
            if current is not None and current.state == LeaseState.RECOVERING:
                raise LeaseRecoveryInProgress(
                    "file lease recovery is already in progress",
                    details={"path": path, "recovery_id": current.recovery_id},
                )
            if current is not None and current.state == LeaseState.ACTIVE:
                if current.client_id == client_id:
                    if now > current.expires_ms:
                        current.state = LeaseState.EXPIRED
                        self.inventory.leases.put(current.lease_id, current)
                    else:
                        return inode, current
                elif now <= current.expires_ms or not allow_expired:
                    raise LeaseAlreadyHeld(
                        "another client owns the active lease",
                        details={
                            "path": path,
                            "owner": current.client_id,
                            "lease_id": current.lease_id,
                            "epoch": current.epoch,
                        },
                    )
            if current is not None and current.state not in (
                LeaseState.CLOSED,
                LeaseState.SUPERSEDED,
                LeaseState.EXPIRED,
            ):
                raise LeaseAlreadyHeld("file lease is not reusable", details={"path": path})

            self._lease_sequence += 1
            lease_id = f"lease-{self._lease_sequence:04d}"
            lease = Lease(
                lease_id=lease_id,
                path=path,
                client_id=client_id,
                epoch=1,
                state=LeaseState.ACTIVE,
                created_ms=now,
                expires_ms=now + lease_ttl_ms,
                renewed_ms=now,
            )
            if current is not None:
                current.state = LeaseState.SUPERSEDED
                self.inventory.leases.put(current.lease_id, current)
            inode.lease_id = lease_id
            inode.state = FileState.OPEN
            inode.file_epoch += 1
            inode.updated_ms = now
            self.inventory.leases.put(lease_id, lease)
            self.files.put(path, inode)
            return inode, lease

    def authorize_lease(
        self,
        lease_id: str,
        epoch: int,
        now_ms: Optional[float] = None,
    ) -> Lease:
        lease = self.inventory.leases.get(lease_id)
        if lease is None:
            raise LeaseFenced("unknown lease", details={"lease_id": lease_id})
        if lease.epoch != epoch or lease.state != LeaseState.ACTIVE:
            raise LeaseFenced(
                "lease epoch or state is fenced",
                details={
                    "lease_id": lease_id,
                    "provided_epoch": epoch,
                    "current_epoch": lease.epoch,
                    "state": lease.state.value,
                },
            )
        now = self.now_ms() if now_ms is None else now_ms
        if now > lease.expires_ms:
            lease.state = LeaseState.EXPIRED
            self.inventory.leases.put(lease_id, lease)
            raise LeaseExpired("lease has expired", details={"lease_id": lease_id})
        return lease

    def renew_lease(self, lease_id: str, epoch: int, ttl_ms: int = 30_000) -> Lease:
        with self._lock:
            lease = self.authorize_lease(lease_id, epoch)
            now = self.now_ms()
            lease.renewed_ms = now
            lease.expires_ms = now + ttl_ms
            self.inventory.leases.put(lease_id, lease)
            return lease

    def close_lease(self, lease_id: str, epoch: int) -> Lease:
        with self._lock:
            lease = self.authorize_lease(lease_id, epoch)
            lease.state = LeaseState.CLOSED
            self.inventory.leases.put(lease_id, lease)
            inode = self.files.get(lease.path)
            if inode is not None and inode.lease_id == lease_id:
                inode.state = FileState.CLOSED
                inode.updated_ms = self.now_ms()
                self.files.put(lease.path, inode)
            return lease

    def allocate_block(self, inode: FileINode) -> BlockRecord:
        with self._lock:
            now = self.now_ms()
            self._block_sequence += 1
            block_id = f"blk-{self._block_sequence:04d}"
            generation_stamp = self.generations.initial(block_id)
            record = BlockRecord(
                block_id=block_id,
                path=inode.path,
                generation_stamp=generation_stamp,
                state=BlockState.UNDER_CONSTRUCTION,
                created_ms=now,
                updated_ms=now,
            )
            self.blocks.put(block_id, record)
            inode.block_ids.append(block_id)
            inode.updated_ms = now
            self.files.put(inode.path, inode)
            return record

    def get_block(self, block_id: str) -> BlockRecord:
        return self.blocks.require(block_id)

    def save_block(self, block: BlockRecord) -> None:
        block.updated_ms = self.now_ms()
        self.blocks.put(block.block_id, block)
        inode = self.files.get(block.path)
        if inode is not None:
            inode.length = sum(
                self.blocks.require(block_id).length for block_id in inode.block_ids
            )
            inode.updated_ms = block.updated_ms
            self.files.put(block.path, inode)

    def begin_recovery(
        self,
        path: str,
        block_id: str,
        client_id: str,
        nn_epoch: int,
        known_acked_offset: int = 0,
        now_ms: Optional[float] = None,
    ) -> RecoveryRecord:
        with self._lock:
            self.check_nn_epoch(nn_epoch)
            now = self.now_ms() if now_ms is None else now_ms
            existing_id = self.recovery_by_block.get(block_id)
            if existing_id is not None:
                existing = self.recoveries[existing_id]
                if existing.state not in (
                    RecoveryState.COMPLETED,
                    RecoveryState.FAILED,
                    RecoveryState.CANCELLED,
                ):
                    return existing
            inode = self.files.require(path)
            block = self.get_block(block_id)
            if block.path != path:
                raise ValueError("block does not belong to path")
            lease = self.inventory.leases.require(inode.lease_id) if inode.lease_id else None
            old_lease_epoch = lease.epoch if lease else 0
            if lease is not None:
                lease.state = LeaseState.RECOVERING
                lease.epoch += 1
                lease.recovery_id = None
                self.inventory.leases.put(lease.lease_id, lease)

            self._recovery_sequence += 1
            recovery_id = f"rec-{self._recovery_sequence:04d}"
            new_generation = self.generations.mint(block_id)
            recovery = RecoveryRecord(
                recovery_id=recovery_id,
                path=path,
                block_id=block_id,
                nn_epoch=nn_epoch,
                client_id=client_id,
                state=RecoveryState.FENCING,
                started_ms=now,
                deadline_ms=now + self.limits.recovery_timeout_ms,
                old_generation_stamp=block.generation_stamp,
                new_generation_stamp=new_generation,
                old_lease_epoch=old_lease_epoch,
                new_lease_epoch=lease.epoch if lease else 0,
                known_acked_offset=known_acked_offset,
            )
            recovery.add_phase("recovery-requested", now, nn_epoch=nn_epoch)
            recovery.add_phase(
                "lease-and-pipeline-fenced",
                now,
                old_lease_epoch=old_lease_epoch,
                new_lease_epoch=recovery.new_lease_epoch,
                new_generation_stamp=new_generation,
            )
            self.recoveries[recovery_id] = recovery
            self.recovery_by_block[block_id] = recovery_id
            if lease is not None:
                lease.recovery_id = recovery_id
                self.inventory.leases.put(lease.lease_id, lease)

            block.state = BlockState.UNDER_RECOVERY
            block.recovery_id = recovery_id
            self.blocks.put(block_id, block)
            inode.state = FileState.RECOVERING
            self.files.put(path, inode)
            return recovery

    def adopt_recovery(self, recovery_id: str, nn_epoch: int) -> RecoveryRecord:
        with self._lock:
            self.check_nn_epoch(nn_epoch)
            recovery = self.recoveries[recovery_id]
            recovery.nn_epoch = nn_epoch
            recovery.attempts += 1
            recovery.add_phase("recovery-adopted-by-current-nn", self.now_ms(),
                               nn_epoch=nn_epoch)
            return recovery

    def complete_recovery(
        self,
        recovery: RecoveryRecord,
        decision_length: int,
        decision_checksum: str,
        quorum_replicas: int,
        now_ms: Optional[float] = None,
        continue_writing: bool = True,
    ) -> RecoveryRecord:
        with self._lock:
            now = self.now_ms() if now_ms is None else now_ms
            if now > recovery.deadline_ms:
                self.fail_recovery(recovery.recovery_id, "RECOVERY_TIMEOUT", now=now)
                raise RecoveryTimeout("recovery deadline exceeded")
            block = self.get_block(recovery.block_id)
            block.generation_stamp = recovery.new_generation_stamp
            block.length = decision_length
            block.committed_length = decision_length
            block.checksum = decision_checksum
            block.state = (
                BlockState.UNDER_CONSTRUCTION if continue_writing else BlockState.COMMITTED
            )
            block.recovery_id = recovery.recovery_id
            self.blocks.put(block.block_id, block)

            inode = self.files.require(recovery.path)
            inode.length = sum(
                self.get_block(existing_id).length for existing_id in inode.block_ids
            )
            inode.state = FileState.OPEN
            self.files.put(recovery.path, inode)
            if inode.lease_id:
                lease = self.inventory.leases.get(inode.lease_id)
                if lease is not None:
                    lease.state = LeaseState.ACTIVE
                    lease.recovery_id = recovery.recovery_id
                    lease.expires_ms = now + 30_000
                    self.inventory.leases.put(lease.lease_id, lease)

            recovery.state = RecoveryState.COMPLETED
            recovery.decision_length = decision_length
            recovery.decision_checksum = decision_checksum
            recovery.quorum_replicas = quorum_replicas
            recovery.completed_ms = now
            recovery.add_phase(
                "recovery-committed",
                now,
                decision_length=decision_length,
                generation_stamp=recovery.new_generation_stamp,
            )
            return recovery

    def fail_recovery(
        self,
        recovery_id: str,
        error_code: str,
        now_ms: Optional[float] = None,
    ) -> RecoveryRecord:
        with self._lock:
            now = self.now_ms() if now_ms is None else now_ms
            recovery = self.recoveries[recovery_id]
            recovery.state = RecoveryState.FAILED
            recovery.error_code = error_code
            recovery.completed_ms = now
            recovery.add_phase("recovery-failed", now, error_code=error_code)
            block = self.blocks.get(recovery.block_id)
            if block is not None:
                block.state = BlockState.FAILED
                self.blocks.put(block.block_id, block)
            inode = self.files.get(recovery.path)
            if inode is not None:
                inode.state = FileState.FAILED
                self.files.put(recovery.path, inode)
            if inode is not None and inode.lease_id:
                lease = self.inventory.leases.get(inode.lease_id)
                if lease is not None:
                    lease.state = LeaseState.RECOVERING
                    self.inventory.leases.put(lease.lease_id, lease)
            return recovery

    def complete_block_close(
        self,
        path: str,
        lease_id: str,
        lease_epoch: int,
        block_id: str,
        final_length: int,
        checksum: str,
        now_ms: Optional[float] = None,
    ) -> FileINode:
        with self._lock:
            now = self.now_ms() if now_ms is None else now_ms
            self.authorize_lease(lease_id, lease_epoch, now)
            inode = self.files.require(path)
            block = self.get_block(block_id)
            if block.path != path:
                raise ValueError("block does not belong to path")
            block.length = final_length
            block.committed_length = final_length
            block.checksum = checksum
            block.state = BlockState.COMPLETE
            self.blocks.put(block_id, block)

            inode.length = sum(
                self.blocks.require(existing_id).length for existing_id in inode.block_ids
            )
            if all(
                self.blocks.require(existing_id).state == BlockState.COMPLETE
                for existing_id in inode.block_ids
            ):
                inode.state = FileState.CLOSED
                lease = self.inventory.leases.require(lease_id)
                lease.state = LeaseState.CLOSED
                self.inventory.leases.put(lease_id, lease)
            inode.updated_ms = now
            self.files.put(path, inode)
            return inode

    def metadata_snapshot(self) -> Dict[str, object]:
        return {
            "nn_id": self.nn_id,
            "nn_epoch": self.nn_epoch,
            "files": [inode.to_dict() for inode in self.files.values()],
            "blocks": [block.to_dict() for block in self.blocks.values()],
            "leases": [lease.to_dict() for lease in self.inventory.leases.values()],
            "recoveries": [record.to_dict() for record in self.recoveries.values()],
            "resource_stats": self.inventory.snapshots(),
            "file_budget": self.files.stats(),
            "block_budget": self.blocks.stats(),
        }
