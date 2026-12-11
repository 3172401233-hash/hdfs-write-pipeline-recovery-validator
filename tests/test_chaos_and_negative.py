import unittest

from hdfs_pipeline_recovery.errors import ViolationCode
from hdfs_pipeline_recovery.naive import run_unsafe_canonical
from hdfs_pipeline_recovery.scenario import run_chaos_case


class NegativeControlTests(unittest.TestCase):
    def test_unsafe_model_reproduces_prompt_incident(self):
        report = run_unsafe_canonical()
        required = {
            ViolationCode.OLD_GENERATION_REUSED,
            ViolationCode.STALE_PACKET_APPENDED,
            ViolationCode.STALE_ACK_ACCEPTED,
            ViolationCode.PARTIAL_BLOCK_SUCCESS,
            ViolationCode.METADATA_LENGTH_MISMATCH,
            ViolationCode.DUPLICATE_LEASE_OWNER,
            ViolationCode.CONFIRMED_DATA_OVERWRITTEN,
        }
        self.assertTrue(report.reproduced)
        self.assertTrue(required.issubset(set(report.codes())))
        self.assertTrue(report.client_success)
        self.assertFalse(report.original_prefix_preserved)
        self.assertNotEqual(
            report.metadata_length, report.replica_lengths["dn-1"]
        )


class ChaosMatrixTests(unittest.TestCase):
    def test_seeded_interleavings_remain_safe_and_fast(self):
        for seed in range(1, 17):
            result = run_chaos_case(seed)
            failed = [check for check in result.checks if not check["passed"]]
            self.assertEqual(failed, [], msg=f"seed {seed}: {failed}")
            self.assertTrue(result.ok, msg=f"seed {seed} did not pass")
            self.assertLessEqual(
                result.summary["recovery_duration_ms"], 10_000,
                msg=f"seed {seed} recovery exceeded SLO",
            )


if __name__ == "__main__":
    unittest.main()
