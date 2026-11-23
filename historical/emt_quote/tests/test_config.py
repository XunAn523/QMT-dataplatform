from __future__ import annotations

import os
from pathlib import Path
import unittest
from unittest.mock import patch

from historical.emt_quote.config import QuoteConnectionSettings
from historical.emt_quote import connection_probe, latest_quote, manual_probe


class QuoteConnectionSettingsTest(unittest.TestCase):
    def test_probe_defaults_read_only_the_project_env_file(self) -> None:
        expected = Path(connection_probe.__file__).with_name(".env")
        for module, arguments in (
            (connection_probe, []),
            (latest_quote, ["600000", "--exchange", "sh"]),
            (manual_probe, ["latest"]),
        ):
            with self.subTest(module=module.__name__):
                with patch.object(module, "load_dotenv", side_effect=RuntimeError("test-stop")) as loader:
                    self.assertEqual(module.main(arguments), 2)
                loader.assert_called_once_with(expected)

    def test_explicit_env_file_still_overrides_the_project_default(self) -> None:
        expected = Path("custom-probe.env")
        with patch.object(connection_probe, "load_dotenv", side_effect=RuntimeError("test-stop")) as loader:
            self.assertEqual(connection_probe.main(["--env-file", str(expected)]), 2)
        loader.assert_called_once_with(expected)

    def test_settings_fail_closed_when_quote_credentials_are_missing(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "DATA_PLATFORM_EMT_QUOTE_HOST"):
                QuoteConnectionSettings.from_env()

    def test_settings_accept_complete_quote_configuration(self) -> None:
        environment = {
            "DATA_PLATFORM_EMT_QUOTE_HOST": "127.0.0.1",
            "DATA_PLATFORM_EMT_QUOTE_PORT": "9300",
            "DATA_PLATFORM_EMT_QUOTE_USER": "quote-user",
            "DATA_PLATFORM_EMT_QUOTE_PASSWORD": "quote-password",
            "DATA_PLATFORM_EMT_QUOTE_CLIENT_ID": "102",
        }
        with patch.dict(os.environ, environment, clear=True):
            settings = QuoteConnectionSettings.from_env()

        self.assertEqual(settings.host, "127.0.0.1")
        self.assertEqual(settings.port, 9300)
        self.assertEqual(settings.username, "quote-user")
        self.assertEqual(settings.client_id, 102)

    def test_settings_reject_invalid_port(self) -> None:
        environment = {
            "DATA_PLATFORM_EMT_QUOTE_HOST": "127.0.0.1",
            "DATA_PLATFORM_EMT_QUOTE_PORT": "70000",
            "DATA_PLATFORM_EMT_QUOTE_USER": "quote-user",
            "DATA_PLATFORM_EMT_QUOTE_PASSWORD": "quote-password",
        }
        with patch.dict(os.environ, environment, clear=True):
            with self.assertRaisesRegex(ValueError, "1..65535"):
                QuoteConnectionSettings.from_env()


if __name__ == "__main__":
    unittest.main()
