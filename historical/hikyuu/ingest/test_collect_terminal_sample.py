import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest.collect_terminal_sample import fetch_raw, validate_request, verify_connection


class SampleTests(unittest.TestCase):
    def test_host_guard(self):
        with patch("platform.system", return_value="Windows"), patch("socket.gethostname", return_value="local"):
            with self.assertRaisesRegex(ValueError, "HOST_MISMATCH"):
                validate_request("remote", "600000.SH", "20200708")

    def test_wrong_directory_cannot_pass_connection_gate(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "config").mkdir()
            (root / "datadir").mkdir()
            (root / "config/xtquantconfig.json").write_text(json.dumps({"port": 58611}))
            api = Mock()
            api.get_data_dir.return_value = str(root / "other")
            with self.assertRaisesRegex(RuntimeError, "DIRECTORY_MISMATCH"):
                verify_connection(api, root)
            api.download_history_data.assert_not_called()

    def test_download_read_contract_and_original_frame(self):
        api = Mock()
        frame = Mock(empty=False)
        api.get_local_data.return_value = {"600000.SH": frame}
        self.assertIs(fetch_raw(api, "600000.SH", "1m", "20200708"), frame)
        api.download_history_data.assert_called_once_with(
            "600000.SH", "1m", "20200708000000", "20200708235959", incrementally=False
        )
        kwargs = api.get_local_data.call_args.kwargs
        self.assertEqual(kwargs["dividend_type"], "none")
        self.assertIs(kwargs["fill_data"], False)
        self.assertEqual(kwargs["count"], -1)

    def test_empty_result_is_failure(self):
        api = Mock()
        api.get_local_data.return_value = {}
        with self.assertRaisesRegex(RuntimeError, "EMPTY_SAMPLE"):
            fetch_raw(api, "600000.SH", "1d", "20200708")


if __name__ == "__main__":
    unittest.main()
