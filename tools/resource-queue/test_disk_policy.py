import json
import subprocess
import sys
import unittest
from unittest.mock import patch
from types import SimpleNamespace
import heavy_check as queue_module
from pathlib import Path
import tempfile

SCRIPT = Path(__file__).with_name("heavy_check.py")

class DiskPolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name)
        self.marker = self.state / "launched"
        self.command = [sys.executable, "-c", f"from pathlib import Path; Path({str(self.marker)!r}).touch()"]
    def policy(self, **extra):
        data = {"min_free_bytes": 2**100, "cleanup_command": []}
        data.update(extra)
        (self.state / "disk-policy.json").write_text(json.dumps(data))
    def run_cli(self, kind="heavy", command=None):
        return subprocess.run([sys.executable, str(SCRIPT), "--state-dir", str(self.state), "--class", kind, "--", *(command or self.command)], capture_output=True, text=True, timeout=5)
    def test_low_disk_denies_new_heavy_child_and_records_reason(self):
        self.policy()
        r = self.run_cli()
        self.assertEqual(r.returncode, 75, r.stderr)
        self.assertFalse(self.marker.exists())
        history = json.loads(subprocess.run([sys.executable, str(SCRIPT), "--state-dir", str(self.state), "--history"], capture_output=True, text=True, timeout=5).stdout)["history"]
        self.assertEqual(history[0]["outcome"], "disk_blocked")
        self.assertIn("disk_guard", history[0])
    def test_exact_maintenance_command_can_run(self):
        self.policy(cleanup_command=self.command)
        r = self.run_cli()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertTrue(self.marker.exists())
    def test_command_prefix_cannot_bypass_policy(self):
        self.policy(cleanup_command=self.command)
        r = self.run_cli(command=self.command+["extra"])
        self.assertEqual(r.returncode, 75, r.stderr)
        self.assertFalse(self.marker.exists())
    def test_light_and_network_not_blocked(self):
        self.policy()
        for kind in ["light", "network"]:
            r = self.run_cli(kind)
            self.assertEqual(r.returncode, 0, r.stderr)
    def test_invalid_policy_fails_closed(self):
        self.policy(min_free_bytes="ten GB")
        r = self.run_cli()
        self.assertEqual(r.returncode, 78, r.stderr)
        self.assertFalse(self.marker.exists())
    def test_protects_state_volume_even_from_external_cwd(self):
        self.policy(min_free_bytes=10)
        with patch.object(queue_module.shutil, "disk_usage", return_value=SimpleNamespace(free=9)) as usage:
            result = queue_module.disk_admission(self.state, "/Volumes/External", self.command)
        self.assertIsNotNone(result)
        usage.assert_called_once_with(self.state.resolve())
    def test_exact_threshold_allows_but_one_byte_below_blocks(self):
        self.policy(min_free_bytes=10)
        with patch.object(queue_module.shutil, "disk_usage", return_value=SimpleNamespace(free=10)):
            self.assertIsNone(queue_module.disk_admission(self.state, str(self.state), self.command))
        with patch.object(queue_module.shutil, "disk_usage", return_value=SimpleNamespace(free=9)):
            self.assertIsNotNone(queue_module.disk_admission(self.state, str(self.state), self.command))
    def test_threshold_zero_allows_command(self):
        self.policy(min_free_bytes=0)
        r = self.run_cli()
        self.assertEqual(r.returncode, 0, r.stderr)

if __name__ == "__main__": unittest.main()
