import copy
import unittest

from aggregate import SECOND, aggregate, check_thresholds


def fixture():
    start = 10 * SECOND
    reports = []
    for shard in range(2):
        samples = []
        for seq in range(shard, 6, 2):
            deadline = start + seq * SECOND // 3
            latency = (seq + 1) * SECOND // 10
            samples.append({
                "seq": seq, "scheduled_ns": deadline, "started_ns": deadline,
                "completed_ns": deadline + latency, "latency_ns": latency,
                "workflow_id": f"wf-{seq}", "run_id": f"run-{seq}",
            })
        reports.append({
            "shards": 2, "shard": shard, "rate": 3, "duration_ns": 2 * SECOND,
            "window_start_ns": start, "window_end_ns": start + 2 * SECOND,
            "measured_from_ns": start, "measured_to_ns": start + 3 * SECOND,
            "cpu_ns": SECOND, "sticky": False, "payload_bytes": 1024,
            "concurrency": 4, "warmup": 5, "task_list": f"queue-{shard}", "cpu_status": str(shard),
            "gomaxprocs": 1, "samples": samples,
        })
    return reports


class AggregateTest(unittest.TestCase):
    def test_global_rate_window_and_percentiles(self):
        summary, tail = aggregate(fixture(), "unique")
        self.assertEqual((summary["scheduled"], summary["successful"]), (6, 6))
        self.assertEqual((summary["completed_in_window"], summary["completed_after_window"]), (5, 1))
        self.assertEqual(summary["in_window_completion_per_s"], 2.5)
        self.assertEqual(summary["middle_half_completion_per_s"], 3)
        self.assertEqual(summary["latency_ms"], {"p50": 300, "p95": 500, "p99": 500})
        self.assertEqual([row["seq"] for row in tail["slow"]], [5])
        self.assertEqual(len(tail["fast"]), 5)

    def test_drops_and_sdk_errors_are_accounted_separately(self):
        reports = fixture()
        reports[0]["samples"][0] = {"seq": 0, "scheduled_ns": 10 * SECOND,
                                    "error": "full", "dropped": True}
        reports[1]["samples"][0]["error"] = "SDK timeout"
        summary, _ = aggregate(reports, "unique")
        self.assertEqual((summary["scheduled"], summary["successful"], summary["failed"], summary["dropped"]),
                         (6, 4, 1, 1))

    def test_qualification_uses_the_window_and_middle_half(self):
        summary, _ = aggregate(fixture(), "unique")
        self.assertEqual(check_thresholds(summary, 2.5, 1), [])
        self.assertEqual(check_thresholds(summary, 2.6, 1), ["durable completion rate below minimum"])

    def test_requires_all_shards_and_consistent_schedule(self):
        reports = fixture()
        with self.assertRaises(ValueError):
            aggregate(reports[:1], "unique")
        with self.assertRaises(ValueError):
            aggregate(reports, "shared")
        incorrect = copy.deepcopy(reports)
        incorrect[1]["samples"][1]["scheduled_ns"] += 1
        with self.assertRaises(ValueError):
            aggregate(incorrect, "unique")
        reports[1]["task_list"] = reports[0]["task_list"]
        self.assertEqual(aggregate(reports, "shared")[0]["successful"], 6)
