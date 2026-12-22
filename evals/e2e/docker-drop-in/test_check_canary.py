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

    def test_missing_or_invalid_evidence(self):
        self.assertFalse(check([], False))
        self.assertFalse(check(self.basic[1:], False))
        for invalid in (None, True, -1, 6, "UNKNOWN"):
            with self.assertRaises(ValueError):
                check(self.basic + [row("sanity", invalid)], False)
