"""HDFS write-pipeline recovery validator.

The package is a deterministic, standard-library reference model and
acceptance runner for generation fencing, lease ownership, pipeline recovery,
packet/ack/close validation, bounded memory and SLO checks.
"""

from .acceptance import run_acceptance
from .bounded import MemoryLimits
from .cluster import HdfsCluster, PacketFault
from .naive import run_unsafe_canonical
from .performance import run_benchmark
from .recovery import RecoveryCoordinator
from .scenario import (
    ScenarioConfig,
    run_canonical_scenario,
    run_chaos_case,
    run_incident,
)

__version__ = "1.0.0"

__all__ = [
    "HdfsCluster",
    "MemoryLimits",
    "PacketFault",
    "RecoveryCoordinator",
    "ScenarioConfig",
    "run_acceptance",
    "run_benchmark",
    "run_canonical_scenario",
    "run_chaos_case",
    "run_incident",
    "run_unsafe_canonical",
    "__version__",
]
