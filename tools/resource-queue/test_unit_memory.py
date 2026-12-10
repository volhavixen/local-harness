import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import unit_memory


GIB = 1024 ** 3


class UnitMemoryAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.state = Path(self.tmp.name)
        self.baselines = mock.patch.dict(unit_memory._swap_baselines, {}, clear=True)
        self.baselines.start()
        self.addCleanup(self.baselines.stop)
        self.clock = mock.patch.object(unit_memory.time, "monotonic", return_value=100.0)
        self.clock.start()
        self.addCleanup(self.clock.stop)

    def tearDown(self):
        self.tmp.cleanup()

    def snapshot(self, *, headroom=8 * GIB, pressure="normal", swap_out_pages=0):
        return unit_memory.MemorySnapshot(
            headroom_bytes=headroom,
            pressure=pressure,
            swap_out_pages=swap_out_pages,
            page_size=4096,
        )

    def test_allows_first_unit_and_uses_one_gib_floor(self):
        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot()):
            self.assertIsNone(unit_memory.unit_memory_admission(self.state, 0))

        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot(headroom=GIB - 1)):
            result = unit_memory.unit_memory_admission(self.state, 0)
        self.assertIsNotNone(result)
        self.assertEqual(result["reason"], "insufficient_memory_headroom")
        self.assertEqual(result["measurements"]["required_headroom_bytes"], GIB)

    def test_second_unit_requires_three_gib_and_a_swap_sample(self):
        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot()):
            self.assertIsNone(unit_memory.unit_memory_admission(self.state, 0))
        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot()):
            result = unit_memory.unit_memory_admission(self.state, 1)
        self.assertEqual(result["reason"], "swap_sample_too_soon")

        with mock.patch.object(unit_memory.time, "monotonic", return_value=102.0):
            with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot(headroom=3 * GIB - 1)):
                result = unit_memory.unit_memory_admission(self.state, 1)
        self.assertIsNotNone(result)
        self.assertEqual(result["reason"], "insufficient_memory_headroom")
        self.assertEqual(result["measurements"]["required_headroom_bytes"], 3 * GIB)

    def test_rapid_polls_keep_original_baseline_until_one_second_sample(self):
        samples = [self.snapshot(swap_out_pages=pages) for pages in (0, 100, 200, 300, 400)]
        with mock.patch.object(unit_memory.time, "monotonic", side_effect=(100, 100.25, 100.5, 100.75, 101.01)):
            with mock.patch.object(unit_memory, "_read_snapshot", side_effect=samples):
                self.assertIsNone(unit_memory.unit_memory_admission(self.state, 0))
                for _ in range(3):
                    result = unit_memory.unit_memory_admission(self.state, 1)
                    self.assertEqual(result["reason"], "swap_sample_too_soon")
                self.assertIsNone(unit_memory.unit_memory_admission(self.state, 1))

    def test_warning_and_critical_pressure_block(self):
        for pressure in ("warning", "critical"):
            with self.subTest(pressure=pressure):
                with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot(pressure=pressure)):
                    result = unit_memory.unit_memory_admission(self.state, 0)
                self.assertIsNotNone(result)
                self.assertEqual(result["reason"], "memory_pressure")
                self.assertEqual(result["measurements"]["pressure"], pressure)

    def test_swap_out_rate_blocks_but_old_swap_use_does_not_exist_in_gate(self):
        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot(swap_out_pages=0)):
            self.assertIsNone(unit_memory.unit_memory_admission(self.state, 0))
        with mock.patch.object(unit_memory.time, "monotonic", return_value=102.0):
            with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot(swap_out_pages=30000)):
                result = unit_memory.unit_memory_admission(self.state, 1)
        self.assertEqual(result["reason"], "high_swap_out_rate")
        self.assertGreater(result["measurements"]["swap_out_bytes_per_second"], 0)

    def test_missing_or_malformed_policy_fails_closed(self):
        policy = self.state / "unit-memory-policy.json"
        policy.write_text("{broken", encoding="utf-8")
        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot()):
            result = unit_memory.unit_memory_admission(self.state, 0)
        self.assertEqual(result["reason"], "invalid_memory_policy")

        policy.write_text(json.dumps({"first_unit_headroom_bytes": 0}), encoding="utf-8")
        with mock.patch.object(unit_memory, "_read_snapshot", return_value=self.snapshot()):
            result = unit_memory.unit_memory_admission(self.state, 0)
        self.assertEqual(result["reason"], "invalid_memory_policy")

    def test_unsupported_or_malformed_telemetry_fails_closed(self):
        with mock.patch.object(unit_memory, "_read_snapshot", side_effect=unit_memory.TelemetryError("bad sample")):
            result = unit_memory.unit_memory_admission(self.state, 0)
        self.assertEqual(result["reason"], "memory_telemetry_unavailable")

    def test_darwin_vm_stat_parser_uses_free_speculative_and_purgeable(self):
        text = """Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free: 10.\nPages speculative: 20.\nPages purgeable: 30.\nPages inactive: 100.\nFile-backed pages: 80.\nPageouts: 40.\nSwapouts: 50.\n"""
        parsed = unit_memory._parse_vm_stat(text)
        self.assertEqual(parsed, (110 * 16384, 50, 16384))

    def test_darwin_kernel_pressure_levels_and_swapouts(self):
        self.assertEqual(unit_memory._darwin_pressure("1\n"), "normal")
        self.assertEqual(unit_memory._darwin_pressure("2\n"), "warning")
        self.assertEqual(unit_memory._darwin_pressure("4\n"), "critical")
        with self.assertRaises(unit_memory.TelemetryError):
            unit_memory._darwin_pressure("3\n")

    def test_linux_psi_pressure_boundaries(self):
        self.assertEqual(unit_memory._linux_pressure("some avg10=9.99 avg60=0 avg300=0 total=1\n"), "normal")
        self.assertEqual(unit_memory._linux_pressure("some avg10=10.0 avg60=0 avg300=0 total=1\n"), "warning")
        self.assertEqual(unit_memory._linux_pressure("some avg10=25 avg60=0 avg300=0 total=1\n"), "critical")


if __name__ == "__main__":
    unittest.main()
