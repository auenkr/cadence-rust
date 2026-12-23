import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from archive_timing import timings


class ArchiveTimingTests(unittest.TestCase):
    def test_match_requires_close_time_and_run_suffix(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "history").mkdir()
            visibility = root / "visibility" / "domain-id"
            visibility.mkdir(parents=True)
            history = root / "history/123456_0.history"
            history.write_text('[{"events":[{"timestamp":10},{"timestamp":2000000000}]}]')
            os.utime(history, ns=(0, 3000000000))
            (visibility / "2000000000_99.visibility").touch()
            (visibility / "10_456.visibility").touch()
            self.assertEqual(next(timings(root))[-1], "missing")
            match = visibility / "2000000000_456.visibility"
            match.touch()
            os.utime(match, ns=(0, 2500000000))
            self.assertEqual(next(timings(root))[2:], (1000000000, 500000000, "paired"))
            (visibility / "2000000000_56.visibility").touch()
            self.assertEqual(next(timings(root))[-1], "ambiguous")
            history.write_text("[]")
            self.assertEqual(next(timings(root))[-1], "unreadable")
