"""Query one latest L1 quote from the EMT V2.27 test environment."""

from __future__ import annotations

import argparse
import json
import sys
import threading
from dataclasses import replace
from pathlib import Path

from .config import QuoteConnectionSettings
from .connection_probe import load_dotenv


EXCHANGE_IDS = {"sh": 1, "sz": 2}
SECURITY_TYPE_IDS = {
    "stock": 0,
    "index": 1,
    "fund": 2,
    "bond": 3,
    "option": 4,
}


def query_latest_quote(
    settings: QuoteConnectionSettings,
    ticker: str,
    exchange: str,
    security_type: str,
    timeout: float,
) -> tuple[str, dict]:
    """Log in, query one latest quote, wait for its callback, and log out."""

    try:
        from vnemtquote import EMTQuoteApi
    except ImportError as exc:
        raise RuntimeError("vnemtquote is unavailable; use historical/emt_quote/.venv Python 3.10") from exc

    completed = threading.Event()
    result: dict = {}
    failure: list[str] = []

    class LatestQuoteApi(EMTQuoteApi):
        def onDisconnected(self, reason):  # noqa: N802 - SDK callback name
            failure.append(f"EMT Quote disconnected with reason {reason}")
            completed.set()

        def onQueryLatestMarketData(self, market_data, error, is_last):  # noqa: N802
            if error and error.get("error_id", 0):
                failure.append(
                    f"EMT Quote query failed with code {error.get('error_id')}: "
                    f"{error.get('error_msg', '')}"
                )
            if market_data is not None:
                result.update(dict(market_data))
            if is_last or failure:
                completed.set()

        def onQueryLatestIndexData(self, index_data, error, is_last):  # noqa: N802
            self.onQueryLatestMarketData(index_data, error, is_last)

    api = LatestQuoteApi()
    log_dir = Path(sys.prefix) / "emt_quote_logs"
    log_dir.mkdir(exist_ok=True)
    api.createPythonQuoteApi(settings.client_id, str(log_dir), 1, 0)
    api.setHeartBeatInterval(5)
    version = str(api.getApiVersion())
    login_result = api.login(
        settings.host,
        settings.port,
        settings.username,
        settings.password,
        1,
        "127.0.0.1",
    )
    if login_result != 0:
        raise RuntimeError(f"EMT Quote login failed with code {login_result}")

    try:
        request_result = api.queryLatestInfo(
            [{"ticker": ticker}],
            1,
            SECURITY_TYPE_IDS[security_type],
            EXCHANGE_IDS[exchange],
        )
        if isinstance(request_result, int) and request_result != 0:
            raise RuntimeError(f"EMT Quote query was rejected with code {request_result}")
        if not completed.wait(timeout):
            raise RuntimeError(f"EMT Quote query timed out after {timeout:g} seconds")
        if failure:
            raise RuntimeError(failure[0])
        if not result:
            raise RuntimeError("EMT Quote query completed without market data")
        return version, result
    finally:
        api.logout()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Query one latest EMT L1 quote.")
    parser.add_argument("ticker", help="security code, for example 600000 or 300059")
    parser.add_argument("--exchange", choices=EXCHANGE_IDS, required=True)
    parser.add_argument("--security-type", choices=SECURITY_TYPE_IDS, default="stock")
    parser.add_argument("--host", help="override the quote host from the selected .env file")
    parser.add_argument("--port", type=int, help="override the quote port from the selected .env file")
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--env-file", type=Path, default=Path(__file__).with_name(".env"))
    args = parser.parse_args(argv)

    try:
        load_dotenv(args.env_file)
        settings = QuoteConnectionSettings.from_env()
        if args.host is not None or args.port is not None:
            settings = replace(
                settings,
                host=args.host or settings.host,
                port=args.port if args.port is not None else settings.port,
            )
        version, quote = query_latest_quote(
            settings,
            ticker=args.ticker,
            exchange=args.exchange,
            security_type=args.security_type,
            timeout=args.timeout,
        )
    except (KeyError, RuntimeError, ValueError) as exc:
        print(f"EMT latest quote failed: {exc}")
        return 2

    print(f"EMT SDK version: {version}")
    print(json.dumps(quote, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
