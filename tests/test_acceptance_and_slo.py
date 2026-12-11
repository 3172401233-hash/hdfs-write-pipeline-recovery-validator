import json
import os
import tempfile
import unittest

from hdfs_pipeline_recovery.__main__ import main
from hdfs_pipeline_recovery.acceptance import _concurrency_check, _memory_bound_checks, run_acceptance
from hdfs_pipeline_recovery.performance import evaluate_cost_model, wall_benchmark


class SloModelTests(unittest.TestCase):
    def test_deterministic_model_meets_70_percent_and_20_percent_p99(self):
        model = evaluate_cost_model()
        self.assertTrue(model["passed"], msg=model["checks"])
        self.assertGreaterEqual(model["throughput"]["ratio"], 0.70)
        self.assertLessEqual(model["p99"]["ratio"], 1.20)

    def test_wall_benchmark_returns_measurable_ratios(self):
        report = wall_benchmark(iterations=256, payload_size=1024, rounds=1)
        self.assertGreater(report["throughput_ratio"], 0.0)
        self.assertGreater(report["p99_ratio"], 0.0)
        self.assertIn("baseline", report)
        self.assertIn("guarded", report)


class ResourceAndConcurrencyTests(unittest.TestCase):
    def test_memory_bounds_are_enforced_and_released(self):
        report = _memory_bound_checks()
        failed = [check for check in report["checks"] if not check["passed"]]
        self.assertEqual(failed, [], msg=failed)
        self.assertTrue(report["passed"])

    def test_concurrent_files_and_single_shared_owner(self):
        report = _concurrency_check(thread_count=4)
        self.assertTrue(report["passed"], msg=report["invariant_issues"])
        self.assertEqual(report["shared_open_results"].count("created"), 1)
        self.assertEqual(report["shared_open_results"].count("rejected"), 3)


class AcceptanceCliTests(unittest.TestCase):
    def test_quick_acceptance_writes_strict_report(self):
        with tempfile.TemporaryDirectory() as directory:
            output = os.path.join(directory, "acceptance.json")
            report = run_acceptance(output_path=output, chaos_cases=3, quick=True)
            self.assertTrue(report["passed"], msg=report["checks"])
            self.assertTrue(os.path.isfile(output))
            with open(output, "r", encoding="utf-8") as handle:
                stored = json.load(handle)
            self.assertTrue(stored["passed"])
            self.assertEqual(stored["chaos"]["passed"], 3)

    def test_cli_demo_and_acceptance_exit_zero(self):
        self.assertEqual(main(["demo"]), 0)
        with tempfile.TemporaryDirectory() as directory:
            output = os.path.join(directory, "cli-acceptance.json")
            exit_code = main([
                "acceptance", "--quick", "--chaos-cases", "2",
                "--output", output,
            ])
            self.assertEqual(exit_code, 0)
            self.assertTrue(os.path.isfile(output))


if __name__ == "__main__":
    unittest.main()
