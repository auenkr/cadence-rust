from contextlib import redirect_stdout
from io import StringIO
import unittest

from check_canary import ADVANCED, BASIC, check


def row(case, status="COMPLETED"):
    return {"type": {"name": f"workflow.{case}"}, "closeStatus": status}


class CanaryTests(unittest.TestCase):
    def setUp(self):
        self.basic = [row(case, 0) for case in BASIC]
        self.advanced = self.basic + [row(case) for case in ADVANCED]

    def test_exclusions(self):
        self.assertTrue(check(self.basic, False))
        self.assertFalse(check(self.basic, True))
        self.assertTrue(check(self.advanced + [row("batch.child", 3),
                                              row("cancellation.external", 2)], True))

    def test_failure_even_with_later_success(self):
        for status in (1, 2, 3, 5, "FAILED", "TIMED_OUT", "TERMINATED", "CANCELED"):
            self.assertFalse(check([row("archival.visibility", status)] + self.advanced, True))
        self.assertFalse(check(self.basic + [row("query", "FAILED")], False))

    def test_failed_case_includes_run_and_timestamps_without_nested_failures(self):
        failed = dict(row("archival.visibility", 1), execution={"runId": "parent-run"},
                      startTime=1798013703262615474, closeTime=1798013884158516717)
        child = dict(row("batch.child", 3), execution={"runId": "nested-run"})
        with redirect_stdout(StringIO()) as output:
            self.assertFalse(check([failed, child] + self.advanced, True))
        report = output.getvalue()
        self.assertIn('"runId": "parent-run"', report)
        self.assertIn('"startTime": 1798013703262615474', report)
        self.assertIn('"closeTime": 1798013884158516717', report)
        self.assertNotIn("nested-run", report)

    def test_missing_or_invalid_evidence(self):
        self.assertFalse(check([], False))
        self.assertFalse(check(self.basic[1:], False))
        for invalid in (None, True, -1, 6, "UNKNOWN"):
            with self.assertRaises(ValueError):
                check(self.basic + [row("sanity", invalid)], False)
