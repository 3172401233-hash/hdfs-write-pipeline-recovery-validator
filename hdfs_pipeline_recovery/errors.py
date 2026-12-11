"""Error types and stable violation codes for the HDFS recovery validator."""

from __future__ import annotations


class HdfsRecoveryError(Exception):
    code = "HDFS_RECOVERY_ERROR"

    def __init__(self, message: str = "", *, details=None):
        super().__init__(message or self.code)
        self.message = message or self.code
        self.details = dict(details or {})

    def to_dict(self):
        return {"code": self.code, "message": self.message, "details": self.details}


class CapacityExceeded(HdfsRecoveryError):
    code = "CAPACITY_EXCEEDED"


class LeaseAlreadyHeld(HdfsRecoveryError):
    code = "LEASE_ALREADY_HELD"


class LeaseRecoveryInProgress(HdfsRecoveryError):
    code = "LEASE_RECOVERY_IN_PROGRESS"


class LeaseFenced(HdfsRecoveryError):
    code = "LEASE_FENCED"


class LeaseExpired(HdfsRecoveryError):
    code = "LEASE_EXPIRED"


class GenerationFenced(HdfsRecoveryError):
    code = "GENERATION_FENCED"


class PipelineFenced(HdfsRecoveryError):
    code = "PIPELINE_FENCED"


class StaleNameNodeEpoch(HdfsRecoveryError):
    code = "STALE_NAMENODE_EPOCH"


class PipelineBroken(HdfsRecoveryError):
    code = "PIPELINE_BROKEN"


class PacketOrderError(HdfsRecoveryError):
    code = "PACKET_ORDER_ERROR"


class ChecksumMismatch(HdfsRecoveryError):
    code = "CHECKSUM_MISMATCH"


class RecoveryQuorumError(HdfsRecoveryError):
    code = "RECOVERY_QUORUM_ERROR"


class RecoveryFailed(HdfsRecoveryError):
    code = "RECOVERY_FAILED"


class RecoveryTimeout(HdfsRecoveryError):
    code = "RECOVERY_TIMEOUT"


class BlockCommitError(HdfsRecoveryError):
    code = "BLOCK_COMMIT_ERROR"


class MetadataLengthMismatch(HdfsRecoveryError):
    code = "METADATA_LENGTH_MISMATCH"


class ReadVerificationError(HdfsRecoveryError):
    code = "READ_VERIFICATION_ERROR"


class AcceptanceFailed(HdfsRecoveryError):
    code = "ACCEPTANCE_FAILED"


class ViolationCode:
    STALE_PACKET_APPENDED = "STALE_PACKET_APPENDED"
    STALE_ACK_ACCEPTED = "STALE_ACK_ACCEPTED"
    STALE_CLOSE_ACCEPTED = "STALE_CLOSE_ACCEPTED"
    OLD_GENERATION_REUSED = "OLD_GENERATION_REUSED"
    OLD_LEASE_WRITES = "OLD_LEASE_WRITES"
    DUPLICATE_LEASE_OWNER = "DUPLICATE_LEASE_OWNER"
    PARTIAL_BLOCK_SUCCESS = "PARTIAL_BLOCK_SUCCESS"
    METADATA_LENGTH_MISMATCH = "METADATA_LENGTH_MISMATCH"
    CONFIRMED_DATA_OVERWRITTEN = "CONFIRMED_DATA_OVERWRITTEN"
    RECOVERY_TIMEOUT = "RECOVERY_TIMEOUT"
    MEMORY_LIMIT_EXCEEDED = "MEMORY_LIMIT_EXCEEDED"
    UNAFFECTED_FILE_FAILED = "UNAFFECTED_FILE_FAILED"
    RECOVERY_NOT_TERMINAL = "RECOVERY_NOT_TERMINAL"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"


SAFE_REJECTION_CODES = frozenset(
    {
        LeaseFenced.code,
        GenerationFenced.code,
        PipelineFenced.code,
        StaleNameNodeEpoch.code,
        LeaseAlreadyHeld.code,
        LeaseRecoveryInProgress.code,
        PacketOrderError.code,
        ChecksumMismatch.code,
    }
)
