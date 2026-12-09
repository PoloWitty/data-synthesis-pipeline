import tempfile
import unittest
from pathlib import Path

from pipeline_runner.controller import ControlError
from pipeline_runner.observability.sync_traces import (
    _local_path, allowed, load_manifest, parse_find, save_manifest,
)


class SyncTraceHelpersTest(unittest.TestCase):
    def test_parse_find_keeps_paths_with_spaces(self):
        rows = parse_find(
            "123 1700000000.5 /root/run/trial/agent/trajectory.json\n"
            "9 1700000001 /root/run/trial/config.json\n"
            "not-a-row\n"
        )
        self.assertEqual(rows, [
            ("/root/run/trial/agent/trajectory.json", 123, 1700000000.5),
            ("/root/run/trial/config.json", 9, 1700000001.0),
        ])

    def test_allowed_limits_trace_files_and_rejects_parent_paths(self):
        root = "/mnt/jobs"
        self.assertTrue(allowed(f"{root}/run/trial/agent/trajectory.json", root))
        self.assertTrue(allowed(f"{root}/run/trial/config.json", root))
        self.assertTrue(allowed(f"{root}/run/trial/result.json", root))
        self.assertFalse(allowed(f"{root}/run/trial/agent/other.json", root))
        self.assertFalse(allowed(f"{root}/run/../trial/config.json", root))

    def test_local_path_rejects_parent_segments(self):
        with self.assertRaises(ControlError):
            _local_path(Path("/local"), "/remote/run/../trial/config.json", "/remote")

    def test_manifest_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "observability" / "trace-sync.json"
            save_manifest(path, {"run/trial/config.json": {"size": 1, "mtime": 2.0}})
            self.assertEqual(load_manifest(path), {
                "run/trial/config.json": {"size": 1, "mtime": 2.0},
            })


if __name__ == "__main__":
    unittest.main()
