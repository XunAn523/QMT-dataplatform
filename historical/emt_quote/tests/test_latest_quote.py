from __future__ import annotations

import sys
import types
import unittest
from unittest.mock import patch

from historical.emt_quote.config import QuoteConnectionSettings
from historical.emt_quote.latest_quote import main, query_latest_quote


class LatestQuoteTest(unittest.TestCase):
    def test_returns_callback_data_and_logs_out(self) -> None:
        calls: dict = {}

        class FakeQuoteApi:
            def createPythonQuoteApi(self, client_id, log_dir, quote_type, log_level):
                calls["create"] = (client_id, quote_type, log_level)

            def setHeartBeatInterval(self, seconds):
                calls["heartbeat"] = seconds

            def getApiVersion(self):
                return "V2.27-test"

            def login(self, host, port, username, password, protocol, local_ip):
                calls["login"] = (host, port, username, password, protocol, local_ip)
                return 0

            def queryLatestInfo(self, tickers, count, security_type, exchange_id):
                calls["query"] = (tickers, count, security_type, exchange_id)
                self.onQueryLatestMarketData(
                    {"ticker": "600000", "last_price": 12.34},
                    {"error_id": 0, "error_msg": ""},
                    True,
                )
                return 0

            def logout(self):
                calls["logout"] = True

        settings = QuoteConnectionSettings(
            host="61.152.230.216",
            port=8093,
            username="test-user",
            password="test-password",
            client_id=101,
        )

        with (
            patch.dict(
                sys.modules,
                {"vnemtquote": types.SimpleNamespace(EMTQuoteApi=FakeQuoteApi)},
            ),
            patch("historical.emt_quote.latest_quote.Path.mkdir"),
        ):
            version, quote = query_latest_quote(settings, "600000", "sh", "stock", 1)

        self.assertEqual(version, "V2.27-test")
        self.assertEqual(quote, {"ticker": "600000", "last_price": 12.34})
        self.assertEqual(calls["query"], ([{"ticker": "600000"}], 1, 0, 1))
        self.assertIs(calls["logout"], True)

    def test_cli_uses_environment_host_and_port_by_default(self) -> None:
        settings = QuoteConnectionSettings(
            host="quote.example.test",
            port=19088,
            username="test-user",
            password="test-password",
        )
        with (
            patch(
                "historical.emt_quote.latest_quote.QuoteConnectionSettings.from_env",
                return_value=settings,
            ),
            patch("historical.emt_quote.latest_quote.load_dotenv"),
            patch(
                "historical.emt_quote.latest_quote.query_latest_quote",
                return_value=("2.7.0", {"ticker": "600000"}),
            ) as query,
        ):
            exit_code = main(["600000", "--exchange", "sh"])

        self.assertEqual(exit_code, 0)
        self.assertEqual(query.call_args.args[0].host, "quote.example.test")
        self.assertEqual(query.call_args.args[0].port, 19088)
