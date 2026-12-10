import unittest
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

from collect_resources import collect, cpu_seconds, parse_cgroups, snapshot


class ResourceCounterTests(unittest.TestCase):
    def test_ready_marker_follows_baseline_and_final_sample_is_included(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            start, end, ready = [base / name for name in ("start", "end", "ready")]
            start.touch()
            def end_measurement(_):
                self.assertTrue(ready.exists())
                end.touch()
            snapshots = [{"frontend": {"cpu_ns": cpu, "memory_bytes": memory,
                                        "anon_bytes": anon, "file_bytes": file}}
                         for cpu, memory, anon, file in ((1000, 10, 2, 4), (2000, 20, 12, 7), (4000, 30, 9, 18))]
            with patch("collect_resources._container_cgroups", return_value={"frontend": (base, "v2")}), \
                 patch("collect_resources.snapshot", side_effect=snapshots), \
                 patch("collect_resources.time.sleep", side_effect=end_measurement):
                collect(.05, base / "out.json", ["frontend"], start, end, ready_event=ready)
            metrics = json.loads((base / "out.json").read_text())["containers"]["frontend"]
            self.assertEqual(metrics["initial_cpu_ns"], 1000)
            self.assertEqual(metrics["final_cpu_ns"], 4000)
            self.assertEqual(metrics["peak_cgroup_memory_bytes"], 30)
            self.assertEqual(metrics["peak_cgroup_anon_bytes"], 12)
            self.assertEqual(metrics["peak_cgroup_file_bytes"], 18)
            self.assertEqual(metrics["cpu_seconds"], .000003)

    def test_snapshot_reads_anon_and_file_from_memory_stat(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            (base / "cpu.stat").write_text("usage_usec 42\n")
            (base / "memory.current").write_text("100\n")
            (base / "memory.stat").write_text("anon 25\nfile 60\nkernel 15\n")
            self.assertEqual(snapshot({"history": (base, "v2")})["history"],
                             {"cpu_ns": 42000, "memory_bytes": 100, "anon_bytes": 25, "file_bytes": 60})

    def test_total_peak_uses_one_sample_and_process_hwm_is_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            output = base / "report.json"
            names = ["history", "mysql"]
            snapshots = [
                {name: {"cpu_ns": cpu, "memory_bytes": memory, "anon_bytes": memory, "file_bytes": 0}
                 for name, memory in zip(names, readings)}
                for cpu, readings in ((1000, (100, 300)), (2000, (200, 150)), (3000, (180, 250)))
            ]
            statuses = [{"pid": 17, "rss_bytes": rss, "hwm_bytes": hwm, "threads": threads}
                        for rss, hwm, threads in ((40, 80, 1), (75, 80, 4), (45, 90, 2))]
            with patch("collect_resources._container_cgroups", return_value=dict.fromkeys(names, (base, "v2"))), \
                 patch("collect_resources.snapshot", side_effect=snapshots), \
                 patch("collect_resources.process_status", side_effect=statuses), \
                 patch("collect_resources.time.monotonic", side_effect=(0, 0, 1, 1)), \
                 patch("collect_resources.time.sleep"):
                collect(0.05, output, names, duration=1, process_pids={"history": 17})
            result = json.loads(output.read_text())
            self.assertEqual(result["peak_total_sampled_cgroup_memory_bytes"], 430)
            self.assertEqual(result["processes"]["history"]["peak_sampled_rss_bytes"], 75)
            self.assertEqual(result["processes"]["history"]["peak_sampled_threads"], 4)
            self.assertEqual(result["processes"]["history"]["after"]["hwm_bytes"], 90)

    def test_unified_cgroup_uses_container_path(self):
        self.assertEqual(parse_cgroups(["0::/system.slice/docker-abc.scope"]),
                         {"": "system.slice/docker-abc.scope"})

    def test_v1_controller_names_are_not_hierarchy_ids(self):
        self.assertEqual(parse_cgroups(["5:cpu,cpuacct:/docker/abc", "6:memory:/docker/abc"]),
                         {"cpu": "docker/abc", "cpuacct": "docker/abc", "memory": "docker/abc"})

    def test_uses_exact_cumulative_counter_delta(self):
        self.assertEqual(cpu_seconds(1_250_000_000, 3_750_000_000), 2.5)

    def test_rejects_counter_reset(self):
        with self.assertRaisesRegex(ValueError, "counter reset"):
            cpu_seconds(3, 2)


if __name__ == "__main__":
    unittest.main()
