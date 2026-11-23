import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from historical.hikyuu.ingest.terminal_preflight import build_report, resolve_data_directory


class TerminalPreflightTests(unittest.TestCase):
    def test_wrong_host_stops_before_reading_terminal(self):
        with patch("platform.system", return_value="Windows"), patch(
            "socket.gethostname", return_value="local-machine"
        ):
            with self.assertRaisesRegex(ValueError, "HOST_MISMATCH"):
                build_report("remote-machine", Path("missing"), Path("missing"))

    def test_relative_data_dir_is_not_resolved_against_working_directory(self):
        with self.assertRaisesRegex(ValueError, "RELATIVE_DATA_DIRECTORY"):
            resolve_data_directory(Path.cwd(), {"data_dir": "datadir"})

    def test_missing_data_dir_defaults_to_terminal_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(resolve_data_directory(root, {}), root / "datadir")

    def test_empty_data_dir_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "INVALID_DATA_DIRECTORY"):
            resolve_data_directory(Path.cwd(), {"data_dir": ""})

    def test_inventory_does_not_echo_config_secrets_or_claim_connection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "config").mkdir()
            (root / "datadir").mkdir()
            (root / "config" / "xtquantconfig.json").write_text(
                json.dumps({"port": 58610, "password": "do-not-echo"}), encoding="utf-8"
            )
            with patch("platform.system", return_value="Windows"), patch(
                "socket.gethostname", return_value="remote"
            ), patch("importlib.util.find_spec", return_value=object()), patch(
                "importlib.metadata.version", return_value="test-version"
            ), patch("sys.version_info", (3, 12, 0)):
                report = build_report("REMOTE", root, root)
            self.assertEqual(report["status"], "INVENTORY_READY")
            self.assertFalse(report["terminal_connected"])
            self.assertFalse(report["market_data_downloaded"])
            self.assertNotIn("do-not-echo", json.dumps(report))


if __name__ == "__main__":
    unittest.main()
