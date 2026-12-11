import unittest

from hdfs_pipeline_recovery.cluster import HdfsCluster
from hdfs_pipeline_recovery.cluster import PacketFault
from hdfs_pipeline_recovery.errors import (
    GenerationFenced,
    LeaseAlreadyHeld,
    PipelineFenced,
    PipelineBroken,
    RecoveryQuorumError,
)
from hdfs_pipeline_recovery.models import (
    Ack,
    BlockState,
    FileState,
    Packet,
    Pipeline,
    RecoveryState,
)
from hdfs_pipeline_recovery.recovery import RecoveryCoordinator
from hdfs_pipeline_recovery.scenario import (
    CANONICAL_PATH,
    deterministic_chunks,
    run_canonical_scenario,
)
from hdfs_pipeline_recovery.storage import DataNode, DataNodeRegistry
from hdfs_pipeline_recovery.bounded import MemoryLimits


class CanonicalScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result = run_canonical_scenario()
        cls.cluster = cls.result.cluster

    def test_all_scenario_checks_pass(self):
        failed = [check for check in self.result.checks if not check["passed"]]
        self.assertEqual(failed, [], msg=failed)
        self.assertTrue(self.result.ok)

    def test_recovery_meets_deadline_and_fences_every_stale_channel(self):
        summary = self.result.summary
        self.assertLessEqual(summary["recovery_duration_ms"], 10_000)
        self.assertEqual(summary["stale_packet_rejected"], 1)
        self.assertEqual(summary["stale_ack_rejected"], 1)
        self.assertEqual(summary["stale_close_rejected"], 1)
        self.assertEqual(summary["old_generation_reuse_rejected"], 1)
        self.assertEqual(summary["stale_nn_epoch_rejected"], 1)
        self.assertGreater(summary["new_generation_stamp"], summary["old_generation_stamp"])

    def test_metadata_and_readable_bytes_remain_consistent(self):
        chunks = deterministic_chunks(9, 256, 20261212)
        original = b"".join(chunks)
        second_payload = b"SECOND-HOLDER-APPEND-" * 18
        actual = self.cluster.read_path(CANONICAL_PATH)
        self.assertEqual(actual, original + second_payload)

        inode = self.cluster.nn.files.require(CANONICAL_PATH)
        block_sum = sum(self.cluster.nn.get_block(block_id).length for block_id in inode.block_ids)
        self.assertEqual(inode.length, len(original) + len(second_payload))
        self.assertEqual(block_sum, inode.length)
        for block_id in inode.block_ids:
            block = self.cluster.nn.get_block(block_id)
            self.assertEqual(block.state, BlockState.COMPLETE)
            self.assertEqual(len(block.checksum), 64)
        self.assertEqual(self.cluster.check_invariants(), [])

    def test_unrelated_file_is_complete(self):
        unrelated = "/data/unrelated-normal.log"
        chunks = deterministic_chunks(6, 128, 20261212 + 777)
        self.assertEqual(self.cluster.read_path(unrelated), b"".join(chunks))


class TokenFencingTests(unittest.TestCase):
    def test_old_pipeline_packet_ack_and_reused_generation_are_fenced(self):
        cluster = HdfsCluster()
        coordinator = RecoveryCoordinator(cluster)
        writer = cluster.create_writer("/direct/a", "client-a")
        old_pipeline = cluster.create_pipeline(writer)
        payload = b"fence-test-" * 32
        ack = writer.send_data(0, payload, offset=0)
        self.assertTrue(writer.handle_ack(ack))

        recovery = coordinator.request_recovery(
            "/direct/a", writer.block.block_id, "client-a", len(payload)
        )
        coordinator.collect_evidence(recovery.recovery_id, cluster.nn.nn_epoch)
        completed, decision_length, _ = coordinator.decide(
            recovery.recovery_id, cluster.nn.nn_epoch
        )
        writer.adopt_recovery(completed)
        self.assertEqual(decision_length, len(payload))

        old_packet = Packet(
            packet_id="old-direct-packet",
            seq=0,
            block_id=writer.block.block_id,
            generation_stamp=recovery.old_generation_stamp,
            pipeline_id=old_pipeline.pipeline_id,
            pipeline_epoch=old_pipeline.epoch,
            lease_id=writer.lease_id,
            lease_epoch=recovery.old_lease_epoch,
            offset=0,
            data=payload,
        )
        with self.assertRaises(PipelineFenced):
            cluster.submit_packet(old_packet)

        rogue = Pipeline(
            pipeline_id="pipe-rogue-direct",
            block_id=writer.block.block_id,
            generation_stamp=recovery.old_generation_stamp,
            epoch=424242,
            lease_id=writer.lease_id,
            lease_epoch=recovery.old_lease_epoch,
            node_ids=["dn-1", "dn-2", "dn-3"],
        )
        cluster.inventory.pipelines.put(rogue.pipeline_id, rogue)
        rogue_packet = Packet(
            packet_id="rogue-direct-packet",
            seq=1,
            block_id=writer.block.block_id,
            generation_stamp=recovery.old_generation_stamp,
            pipeline_id=rogue.pipeline_id,
            pipeline_epoch=rogue.epoch,
            lease_id=writer.lease_id,
            lease_epoch=recovery.old_lease_epoch,
            offset=len(payload),
            data=b"rogue",
        )
        with self.assertRaises(GenerationFenced):
            cluster.submit_packet(rogue_packet)

        stale_ack = Ack(
            ack_id="stale-direct-ack",
            packet_id="old-direct-packet",
            seq=0,
            block_id=writer.block.block_id,
            generation_stamp=recovery.old_generation_stamp,
            pipeline_id=old_pipeline.pipeline_id,
            pipeline_epoch=old_pipeline.epoch,
            lease_id=writer.lease_id,
            lease_epoch=recovery.old_lease_epoch,
            offset=len(payload),
        )
        self.assertFalse(writer.handle_ack(stale_ack))

        writer.create_new_pipeline()
        writer.close_write(len(payload))
        self.assertEqual(cluster.read_path("/direct/a"), payload)


class LeaseOwnershipTests(unittest.TestCase):
    def test_only_one_active_owner_and_later_holder_appends(self):
        cluster = HdfsCluster()
        writer_a = cluster.create_writer("/lease/file", "client-a")
        cluster.create_pipeline(writer_a)
        with self.assertRaises(LeaseAlreadyHeld):
            cluster.reopen_writer("/lease/file", "client-b")

        writer_a.close_write(0)

        writer_b = cluster.reopen_writer("/lease/file", "client-b")
        writer_b.block = cluster.nn.allocate_block(writer_b.inode)
        cluster.create_pipeline(writer_b)
        payload_b = b"new-owner-append-" * 16
        writer_b.send_data(0, payload_b, offset=0)
        writer_b.close_write(len(payload_b))

        self.assertEqual(cluster.read_path("/lease/file"), payload_b)
        self.assertEqual(cluster.check_invariants(), [])


class RecoveryFailureTests(unittest.TestCase):
    def test_insufficient_quorum_marks_block_and_file_failed_explicitly(self):
        limits = MemoryLimits(min_recovery_replicas=2)
        nodes = DataNodeRegistry([DataNode("dn-only")])
        cluster = HdfsCluster(limits=limits, data_nodes=nodes)
        writer = cluster.create_writer("/failure/file", "client-a")
        cluster.create_pipeline(writer, node_ids=["dn-only"])
        writer.send_data(0, b"failure-prefix", offset=0)

        coordinator = RecoveryCoordinator(cluster)
        recovery = coordinator.request_recovery(
            "/failure/file", writer.block.block_id, "client-a", 14
        )
        coordinator.collect_evidence(recovery.recovery_id, cluster.nn.nn_epoch)
        with self.assertRaises(RecoveryQuorumError):
            coordinator.decide(recovery.recovery_id, cluster.nn.nn_epoch)

        record = cluster.nn.recoveries[recovery.recovery_id]
        self.assertEqual(record.state, RecoveryState.FAILED)
        self.assertEqual(cluster.nn.get_block(writer.block.block_id).state, BlockState.FAILED)
        self.assertEqual(cluster.nn.files.require("/failure/file").state, FileState.FAILED)
        self.assertNotIn(f"pending-{recovery.recovery_id}", cluster.inventory.pending_blocks)


class RecoveryCommitTests(unittest.TestCase):
    def test_recovery_commits_verified_prefix_as_terminal_block_state(self):
        cluster = HdfsCluster()
        coordinator = RecoveryCoordinator(cluster)
        path = "/recovery-only/file"
        writer = cluster.create_writer(path, "client-a")
        cluster.create_pipeline(writer)
        chunks = [bytes([index]) * 64 for index in range(4)]
        confirmed_length = 3 * 64

        for seq in range(3):
            writer.send_data(seq, chunks[seq], offset=seq * 64)
        try:
            writer.send_data(
                3, chunks[3], offset=confirmed_length,
                fault=PacketFault(fail_before_node="dn-2"),
            )
        except PipelineBroken:
            pass

        recovery = coordinator.request_recovery(
            path, writer.block.block_id, "client-a", confirmed_length
        )
        coordinator.collect_evidence(recovery.recovery_id, cluster.nn.nn_epoch)
        completed, decision_length, _ = coordinator.decide(
            recovery.recovery_id, cluster.nn.nn_epoch, continue_writing=False
        )

        block = cluster.nn.get_block(writer.block.block_id)
        self.assertEqual(completed.state, RecoveryState.COMPLETED)
        self.assertEqual(decision_length, confirmed_length)
        self.assertEqual(block.state, BlockState.COMMITTED)
        self.assertEqual(block.generation_stamp, recovery.new_generation_stamp)
        self.assertEqual(cluster.read_path(path), b"".join(chunks[:3]))
        self.assertLessEqual(completed.duration_ms, 10_000)
        self.assertEqual(cluster.check_invariants(), [])


if __name__ == "__main__":
    unittest.main()
