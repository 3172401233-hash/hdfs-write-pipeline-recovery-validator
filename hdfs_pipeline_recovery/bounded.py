"""Hard-capped in-memory containers used by the recovery simulator."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, Iterator, Optional, Tuple

from .errors import CapacityExceeded


@dataclass
class ResourceStats:
    name: str
    max_items: int
    current_items: int
    max_bytes: int
    current_bytes: int
    peak_items: int
    peak_bytes: int

    def to_dict(self) -> Dict[str, int | str]:
        return {
            "name": self.name,
            "max_items": self.max_items,
            "current_items": self.current_items,
            "max_bytes": self.max_bytes,
            "current_bytes": self.current_bytes,
            "peak_items": self.peak_items,
            "peak_bytes": self.peak_bytes,
        }


class ResourceBudget:
    def __init__(self, name: str, max_items: int, max_bytes: int = 0):
        if max_items < 0 or max_bytes < 0:
            raise ValueError("resource limits must be non-negative")
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.current_items = 0
        self.current_bytes = 0
        self.peak_items = 0
        self.peak_bytes = 0
        self.rejected = 0

    def reserve(self, items: int = 1, byte_count: int = 0) -> None:
        if items < 0 or byte_count < 0:
            raise ValueError("reservation amounts must be non-negative")
        next_items = self.current_items + items
        next_bytes = self.current_bytes + byte_count
        if next_items > self.max_items or next_bytes > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} budget exhausted",
                details={
                    "resource": self.name,
                    "requested_items": items,
                    "requested_bytes": byte_count,
                    "current_items": self.current_items,
                    "current_bytes": self.current_bytes,
                    "max_items": self.max_items,
                    "max_bytes": self.max_bytes,
                },
            )
        self.current_items = next_items
        self.current_bytes = next_bytes
        self.peak_items = max(self.peak_items, self.current_items)
        self.peak_bytes = max(self.peak_bytes, self.current_bytes)

    def release(self, items: int = 1, byte_count: int = 0) -> None:
        self.current_items = max(0, self.current_items - items)
        self.current_bytes = max(0, self.current_bytes - byte_count)

    def snapshot(self) -> ResourceStats:
        return ResourceStats(
            self.name,
            self.max_items,
            self.current_items,
            self.max_bytes,
            self.current_bytes,
            self.peak_items,
            self.peak_bytes,
        )


def default_size(value: Any) -> int:
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    memory_bytes = getattr(value, "memory_bytes", None)
    if isinstance(memory_bytes, int):
        return memory_bytes
    return 64


class BoundedMap:
    """Dictionary with simultaneous entry and logical-byte hard limits."""

    def __init__(
        self,
        name: str,
        max_items: int,
        max_bytes: int = 0,
        size_fn: Optional[Callable[[Any], int]] = None,
    ):
        self.budget = ResourceBudget(name, max_items, max_bytes)
        self._data: Dict[str, Any] = {}
        self._size_fn = size_fn or default_size

    def put(self, key: str, value: Any) -> None:
        new_size = max(0, int(self._size_fn(value)))
        if key in self._data:
            old_size = max(0, int(self._size_fn(self._data[key])))
            delta = new_size - old_size
            if delta > 0:
                self.budget.reserve(0, delta)
            elif delta < 0:
                self.budget.release(0, -delta)
        else:
            self.budget.reserve(1, new_size)
        self._data[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def require(self, key: str) -> Any:
        try:
            return self._data[key]
        except KeyError as exc:
            raise KeyError(f"{self.budget.name}: missing key {key!r}") from exc

    def pop(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        self.budget.release(1, max(0, int(self._size_fn(value))))
        return value

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.put(key, value)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def keys(self):
        return self._data.keys()

    def values(self):
        return self._data.values()

    def items(self):
        return self._data.items()

    def clear(self) -> None:
        self._data.clear()
        self.budget.current_items = 0
        self.budget.current_bytes = 0

    def stats(self) -> Dict[str, int | str]:
        return self.budget.snapshot().to_dict()


class BoundedQueue:
    """FIFO queue whose item count and accounted bytes cannot grow without bound."""

    def __init__(
        self,
        name: str,
        max_items: int,
        max_bytes: int = 0,
        size_fn: Optional[Callable[[Any], int]] = None,
    ):
        self.budget = ResourceBudget(name, max_items, max_bytes)
        self._items: Deque[Any] = deque()
        self._size_fn = size_fn or default_size

    def push(self, item: Any) -> None:
        size = max(0, int(self._size_fn(item)))
        self.budget.reserve(1, size)
        self._items.append(item)

    def pop(self) -> Any:
        item = self._items.popleft()
        self.budget.release(1, max(0, int(self._size_fn(item))))
        return item

    def peek(self) -> Any:
        return self._items[0]

    def clear(self) -> None:
        self._items.clear()
        self.budget.current_items = 0
        self.budget.current_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def __bool__(self) -> bool:
        return bool(self._items)

    def stats(self) -> Dict[str, int | str]:
        return self.budget.snapshot().to_dict()


class BoundedRing:
    """Fixed-size audit/history ring; oldest records are discarded."""

    def __init__(self, name: str, max_items: int = 1000):
        if max_items <= 0:
            raise ValueError("ring capacity must be positive")
        self.name = name
        self.max_items = max_items
        self._items: Deque[Any] = deque(maxlen=max_items)
        self.discarded = 0

    def append(self, item: Any) -> None:
        if len(self._items) == self.max_items:
            self.discarded += 1
        self._items.append(item)

    def list(self) -> list:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def stats(self) -> Dict[str, int | str]:
        return {
            "name": self.name,
            "max_items": self.max_items,
            "current_items": len(self._items),
            "discarded": self.discarded,
        }


@dataclass
class ResourceInventory:
    pipelines: BoundedMap
    packets: BoundedMap
    leases: BoundedMap
    pending_blocks: BoundedMap
    events: BoundedRing

    def snapshots(self) -> Dict[str, Dict[str, Any]]:
        return {
            "pipelines": self.pipelines.stats(),
            "packets": self.packets.stats(),
            "leases": self.leases.stats(),
            "pending_replication_blocks": self.pending_blocks.stats(),
            "audit_events": self.events.stats(),
        }


@dataclass
class MemoryLimits:
    max_pipelines: int = 32
    max_pipeline_nodes: int = 16
    max_packets: int = 8192
    max_packet_bytes: int = 64 * 1024 * 1024
    max_leases: int = 256
    max_lease_bytes: int = 1024 * 1024
    max_pending_replications: int = 128
    max_pending_replication_bytes: int = 256 * 1024 * 1024
    max_audit_events: int = 4096
    recovery_timeout_ms: int = 10_000
    min_recovery_replicas: int = 2

    def build_inventory(self) -> ResourceInventory:
        return ResourceInventory(
            pipelines=BoundedMap(
                "pipelines", self.max_pipelines, max_bytes=self.max_pipelines * 512
            ),
            packets=BoundedMap(
                "packets", self.max_packets, max_bytes=self.max_packet_bytes
            ),
            leases=BoundedMap(
                "leases", self.max_leases, max_bytes=self.max_lease_bytes
            ),
            pending_blocks=BoundedMap(
                "pending_replication_blocks",
                self.max_pending_replications,
                max_bytes=self.max_pending_replication_bytes,
            ),
            events=BoundedRing("audit_events", self.max_audit_events),
        )

    def to_dict(self) -> Dict[str, int]:
        return {
            "max_pipelines": self.max_pipelines,
            "max_pipeline_nodes": self.max_pipeline_nodes,
            "max_packets": self.max_packets,
            "max_packet_bytes": self.max_packet_bytes,
            "max_leases": self.max_leases,
            "max_lease_bytes": self.max_lease_bytes,
            "max_pending_replications": self.max_pending_replications,
            "max_pending_replication_bytes": self.max_pending_replication_bytes,
            "max_audit_events": self.max_audit_events,
            "recovery_timeout_ms": self.recovery_timeout_ms,
            "min_recovery_replicas": self.min_recovery_replicas,
        }
