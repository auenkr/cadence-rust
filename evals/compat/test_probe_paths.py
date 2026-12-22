import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from probe_paths import ROOT, cargo_target, ringpop_module


class ProbePathTests(unittest.TestCase):
    def test_default_uses_workspace(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(cargo_target(ROOT), ROOT / "rust/target")

    def test_absolute_target_does_not_fall_back_to_workspace(self):
        with tempfile.TemporaryDirectory() as temp:
            missing = Path(temp) / "clean"
            with patch.dict(os.environ, CARGO_TARGET_DIR=str(missing)):
                self.assertEqual(cargo_target(ROOT / "rust"), missing)

    def test_relative_target_uses_build_working_directory(self):
        with patch.dict(os.environ, CARGO_TARGET_DIR="ci"):
            self.assertEqual(cargo_target(ROOT), ROOT / "ci")
            self.assertEqual(cargo_target(ROOT / "rust"), ROOT / "rust/ci")

    @patch("probe_paths.subprocess.check_output")
    def test_wrong_ringpop_version_is_rejected(self, download):
        download.return_value = '{"Path":"github.com/uber/ringpop-go","Version":"v0.9.0"}'
        with self.assertRaisesRegex(RuntimeError, "v0.10.0"):
            ringpop_module()
