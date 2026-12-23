import json
from pathlib import Path
import tempfile
import unittest

from compare_suite import aggregate, build
from report import main as report


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.stage = {
            "mode": "capacity", "rate": 7, "exit_code": 0,
            "manifest": {"service": "history", "source_head": "tested-source", "head": "tested-harness",
                         "duration": 10, "repetitions": 1, "repetition_offset": 2},
            "runs": {
                "02-rust": {"measured": 70, "correct": 70, "generator_valid": True,
                            "errors": {}, "target_met": True, "completions_per_second": 7}
            },
        }

    def render(self):
        path = self.root / "suite-summary.json"
        path.write_text(json.dumps({"service": "history", "stages": [self.stage]}))
        return build([path], [])

    def test_capacity_only_uses_supplied_provenance_and_repetitions(self):
        text = self.render()
        self.assertIn("tested-source", text)
        self.assertIn("tested-harness", text)
        self.assertIn("| rust | 1/1 | target met | 70 | 0 | 7.00 |", text)
        self.assertIn("| go | 0/1 | incomplete or invalid", text)
        self.assertIn("Highest passing tested rate for rust was 7 starts/s", text)
        self.assertNotIn("2026-11-14", text)

    def test_alternate_smt_is_excluded_from_capacity_claim(self):
        manifest = self.stage["manifest"]
        manifest.update(cpu_affinity={"services_and_db": [2, 3]},
                        thread_siblings={"1": "0-1", "2": "2-3", "3": "2-3"})
        self.assertIn("share a core", self.render())
        manifest.update(alternate_smt=True, cpu_affinity={"services_and_db": [1, 3]})
        text = self.render()
        self.assertIn("span two cores", text)
        self.assertIn("diagnostic only", text)
        self.assertNotIn("Highest passing tested rate", text)

    def test_all_requires_matching_live_hashes_and_counts_worker_resources(self):
        live = dict(frontend="a"*64, matching="a"*64, history="b"*64, worker="c"*64)
        self.stage["manifest"].update(
            service="all", rust_binary_sha256="a"*64 + "  /usr/local/bin/cadence-server",
            rust_history_binary_sha256="b"*64, rust_worker_binary_sha256="c"*64,
            running_sha256={"02-rust": live},
        )
        self.stage["runs"]["02-rust"]["resources"] = {"containers": {
            f"test-{name}-1": {"average_cpu_cores": 0.25} for name in live
        }}
        result = aggregate(self.stage, "rust")
        self.assertTrue(result["target_met"])
        self.assertEqual(result["cpu"], 1)
        live["worker"] = "go"
        self.assertFalse(aggregate(self.stage, "rust")["complete"])
        del live["worker"]
        self.assertFalse(aggregate(self.stage, "rust")["complete"])

    def test_cpu_cost_uses_all_five_containers_and_complete_runs(self):
        run = self.stage["runs"]["02-rust"]
        containers = {f"test-{s}-1": {"cpu_seconds": 0.07, "average_cpu_cores": 0.25}
                      for s in ("frontend", "matching", "history", "worker", "mysql")}
        run["resources"] = {"containers": containers}
        self.assertIn("5.00 CPU-ms per workflow, including 1.00 CPU-ms for MySQL", self.render())
        self.assertEqual(aggregate(self.stage, "rust")["cpu"], 1)
        run["correct"] = 69
        self.assertNotIn("CPU-ms per workflow", self.render())
        run["correct"] = 70
        del containers["test-mysql-1"]
        self.assertNotIn("CPU-ms per workflow", self.render())

    def test_fixed_rate_is_not_a_capacity_result(self):
        self.stage["mode"] = "fixed"
        self.assertNotIn("Highest passing tested rate", self.render())

    def test_suite_service_cannot_be_downgraded_by_missing_manifest_fields(self):
        self.assertFalse(aggregate(self.stage, "rust", "all")["complete"])
        del self.stage["manifest"]["service"]
        self.assertFalse(aggregate(self.stage, "rust", "all")["complete"])

    def test_recovery_report_distinguishes_completion_from_recovery(self):
        self.stage["mode"] = "recovery"
        self.assertIn("recovery missed", self.render())
        self.stage["runs"]["02-rust"]["recovery"] = {
            "recovered": True, "seconds_after_restore": 5,
        }
        self.assertIn("recovery missed", self.render())
        self.stage["runs"]["02-rust"]["fault"] = dict(
            kind="mysql TCP INPUT DROP", blocked_unix_seconds=97, restored_unix_seconds=100)
        self.assertIn("| rust | 1/1 | recovered |", self.render())

    def test_partial_or_failed_stage_cannot_claim_throughput(self):
        for change in ({"exit_code": 124}, {"failures": {"02-rust": "collector"}},
                       {"runs": {"01-rust": self.stage["runs"]["02-rust"]}}):
            with self.subTest(change=change):
                result = aggregate(dict(self.stage, **change), "rust")
                self.assertFalse(result["target_met"])
                self.assertIsNone(result["throughput"])

    def test_invalid_generator_and_incorrect_count_override_target_flag(self):
        run = self.stage["runs"]["02-rust"]
        for change in ({"generator_valid": False}, {"correct": 69}, {"errors": {"timeout": 1}}):
            stage = dict(self.stage, runs={"02-rust": dict(run, **change)})
            self.assertFalse(aggregate(stage, "rust")["complete"])

    def test_empty_input_cannot_create_a_report(self):
        with self.assertRaisesRegex(ValueError, "no suite"):
            build([], [])

    def test_runner_failure_takes_precedence_over_sample_files(self):
        (self.root / "manifest.json").write_text("{}")
        (self.root / "00-rust-failure.json").write_text('{"error":"collector failed"}')
        (self.root / "00-rust-samples.jsonl").write_text("{}")
        with self.assertRaisesRegex(ValueError, "00-rust-failure"):
            report(self.root)
