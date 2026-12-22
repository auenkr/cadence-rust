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
            "manifest": {"source_head": "tested-source", "head": "tested-harness",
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
