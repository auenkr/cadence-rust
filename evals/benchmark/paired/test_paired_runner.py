import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_compare import run as sample_run


spec = importlib.util.spec_from_file_location(
    "paired_runner", Path(__file__).resolve().parents[2] / "e2e/frontend-gate/benchmark/paired-run.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class PairedRunnerTests(unittest.TestCase):
    def test_summary_lists_image_hashes_and_anonymous_memory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            out = root / "paired-benchmark"
            out.mkdir()
            (out / "host.json").write_text(json.dumps({"rust_services": ["frontend", "matching", "history"]}))
            (out / "source.txt").write_text("source")
            for arm, digit, anon in (("go", "1", 30), ("rust", "2", 11)):
                (root / f"{arm}-binary.sha256").write_text(f"{digit * 64}  cadence-server\n")
                (out / f"result-00-{arm}-c1.json").write_text(json.dumps(sample_run(arm, concurrency=1)))
                resources = {"schema_version": 2, "duration_seconds": 1, "containers": {
                    "history": {"cpu_seconds": 1, "average_cpu_cores": 1,
                                "peak_cgroup_memory_bytes": 100 * 1048576,
                                "peak_cgroup_anon_bytes": anon * 1048576}}}
                (out / f"resources-00-{arm}-c1.json").write_text(json.dumps(resources))
            with patch.object(runner, "OUT", out):
                runner.write_summary(1, [1])
            markdown = (out / "comparison-c1.md").read_text()
            self.assertIn("Rust Frontend + Matching + History and Go system Worker", markdown)
            self.assertIn("Go peak anon (MiB) | Rust peak anon (MiB)", markdown)
            self.assertIn("| 30.00 | 11.00 | -19.00 |", markdown)
            self.assertIn("1" * 64, markdown)
            self.assertIn("2" * 64, markdown)

    def test_stale_markers_and_measurements_are_removed_before_collection(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = [Path(directory) / name for name in ("start", "end", "ready", "result.json", "resources.json")]
            for path in paths:
                path.write_text("old measurement")
            runner.prepare_measurement_files(paths)
            self.assertTrue(all(not path.exists() for path in paths))
            runner.prepare_measurement_files(paths)

    def test_marker_cleanup_failure_is_not_ignored(self):
        with patch.object(Path, "unlink", side_effect=PermissionError("marker cannot be removed")):
            with self.assertRaisesRegex(PermissionError, "cannot be removed"):
                runner.prepare_measurement_files(["start"])

    def test_timed_out_commands_preserve_exit_and_command_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "out"
            output.mkdir()
            with patch.object(runner, "ROOT", root), patch.object(runner, "OUT", output), \
                 patch.object(runner, "EVENTS", []), \
                 patch.object(runner.subprocess, "run", side_effect=subprocess.TimeoutExpired("driver", 1)):
                with self.assertRaisesRegex(RuntimeError, "exited 124"):
                    runner.run(["driver", "--requests", "100"], "measured", timeout=1)
                self.assertEqual(runner.EVENTS[0]["exit_code"], 124)
                self.assertEqual(runner.EVENTS[0]["command"], "driver --requests 100")
                self.assertIn("timeout", (output / "measured.log").read_text())
                self.assertTrue((output / "commands.json").exists())


if __name__ == "__main__":
    unittest.main()
