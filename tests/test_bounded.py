import unittest

from hdfs_pipeline_recovery.bounded import (
    BoundedMap,
    BoundedQueue,
    BoundedRing,
    MemoryLimits,
    ResourceBudget,
)
from hdfs_pipeline_recovery.errors import CapacityExceeded


class ResourceBudgetTests(unittest.TestCase):
    def test_item_and_byte_limits_are_hard(self):
        budget = ResourceBudget("packets", max_items=2, max_bytes=100)
        budget.reserve(1, 60)
        budget.reserve(1, 30)
        with self.assertRaises(CapacityExceeded):
            budget.reserve(1, 10)
        with self.assertRaises(CapacityExceeded):
            budget.reserve(1, 0)
        budget.release(1, 30)
        budget.reserve(1, 40)
        self.assertEqual(budget.current_items, 2)
        self.assertEqual(budget.current_bytes, 100)
        self.assertGreaterEqual(budget.peak_items, 2)
        self.assertGreaterEqual(budget.peak_bytes, 100)

    def test_negative_limits_rejected(self):
        with self.assertRaises(ValueError):
            ResourceBudget("bad", max_items=-1)


class BoundedMapTests(unittest.TestCase):
    def test_entry_cap_and_release_reuse(self):
        values = {f"k{i}": type("V", (), {"memory_bytes": 16})() for i in range(3)}
        bounded = BoundedMap("leases", max_items=2, max_bytes=1024)
        bounded.put("k0", values["k0"])
        bounded.put("k1", values["k1"])
        with self.assertRaises(CapacityExceeded):
            bounded.put("k2", values["k2"])
        bounded.pop("k0")
        bounded.put("k2", values["k2"])
        self.assertEqual(set(bounded.keys()), {"k1", "k2"})

    def test_byte_budget_uses_explicit_size_function(self):
        bounded = BoundedMap(
            "packets", max_items=10, max_bytes=100,
            size_fn=lambda value: value["bytes"],
        )
        bounded.put("p0", {"bytes": 60})
        with self.assertRaises(CapacityExceeded):
            bounded.put("p1", {"bytes": 50})
        bounded.put("p1", {"bytes": 40})
        self.assertEqual(bounded.stats()["current_bytes"], 100)

    def test_upsert_adjusts_accounting(self):
        bounded = BoundedMap("blocks", max_items=1, max_bytes=100)
        bounded.put("b", type("V", (), {"memory_bytes": 40})())
        bounded.put("b", type("V", (), {"memory_bytes": 20})())
        self.assertEqual(len(bounded), 1)
        self.assertEqual(bounded.stats()["current_bytes"], 20)


class BoundedQueueAndRingTests(unittest.TestCase):
    def test_queue_caps_items_and_bytes(self):
        queue = BoundedQueue("pending", max_items=2, max_bytes=100,
                             size_fn=lambda item: len(item))
        queue.push(b"abc")
        queue.push(b"defgh")
        with self.assertRaises(CapacityExceeded):
            queue.push(b"xyz")
        self.assertEqual(queue.pop(), b"abc")
        queue.push(b"ij")
        self.assertEqual(len(queue), 2)

    def test_ring_discards_old_records(self):
        ring = BoundedRing("events", max_items=4)
        for index in range(10):
            ring.append(index)
        self.assertEqual(ring.list(), [6, 7, 8, 9])
        self.assertEqual(ring.discarded, 6)


class MemoryLimitsTests(unittest.TestCase):
    def test_inventory_has_independent_four_resource_budgets(self):
        inventory = MemoryLimits().build_inventory()
        stats = inventory.snapshots()
        self.assertEqual(stats["pipelines"]["max_items"], 32)
        self.assertEqual(stats["packets"]["max_items"], 8192)
        self.assertEqual(stats["leases"]["max_items"], 256)
        self.assertEqual(stats["pending_replication_blocks"]["max_items"], 128)
        self.assertEqual(stats["audit_events"]["max_items"], 4096)


if __name__ == "__main__":
    unittest.main()
