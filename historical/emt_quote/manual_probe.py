"""Manually exercise one EMT Quote API action at a time, without database writes."""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from dataclasses import replace
from datetime import datetime
from pathlib import Path

from .config import QuoteConnectionSettings
from .connection_probe import load_dotenv


EXCHANGES = {"sh": 1, "sz": 2}
TICKER_TYPES = {"stock": 0, "index": 1, "fund": 2, "bond": 3, "option": 4}
QUERY_ACTIONS = {
    "all-tickers",
    "all-tickers-full",
    "latest",
    "latest-price",
    "minute",
    "minute-history",
}
SUBSCRIPTION_ACTIONS = {
    "sub-market",
    "sub-index",
    "sub-minute",
    "sub-all-market",
    "sub-all-index",
    "sub-all-minute",
}
L2_ACTIONS = {
    "sub-tick-by-tick",
    "sub-all-tick-by-tick",
    "sub-order-book",
    "sub-all-order-book",
}
SUBSCRIPTION_ACTIONS |= L2_ACTIONS


def _as_dict(value: object) -> dict:
    return dict(value) if value is not None else {}


def run_action(
    settings: QuoteConnectionSettings,
    action: str,
    ticker: str,
    exchange: str,
    security_type: str,
    date: int | None,
    duration: float,
    quote_level: int,
) -> dict:
    """Log in, execute exactly one query or bounded subscription, and log out."""

    if action == "minute-history" and date is None:
        raise ValueError("minute-history requires a yyyyMMdd date")

    try:
        from vnemtquote import EMTQuoteApi
    except ImportError as exc:
        raise RuntimeError("vnemtquote is unavailable; use historical/emt_quote/.venv Python 3.10") from exc

    finished = threading.Event()
    result: dict = {"action": action, "records": 0, "sample": None, "errors": []}

    class ManualProbeApi(EMTQuoteApi):
        def _record_result(self, data, error=None, is_last=False):
            if error and error.get("error_id", 0):
                result["errors"].append(_as_dict(error))
            if data is not None:
                result["records"] += 1
                if result["sample"] is None:
                    result["sample"] = _as_dict(data)
            if is_last or result["errors"]:
                finished.set()

        def onError(self, error):  # noqa: N802
            result["errors"].append(_as_dict(error))
            finished.set()

        def onDisconnected(self, reason):  # noqa: N802
            result["errors"].append({"disconnected": reason})
            finished.set()

        def onQueryAllTickers(self, data, error, is_last):  # noqa: N802
            if data is not None:
                data_dict = _as_dict(data)
                result.setdefault("samples_by_ticker_type", {}).setdefault(
                    str(data_dict.get("ticker_type")), data_dict
                )
            self._record_result(data, error, is_last)

        def onQueryAllTickersFullInfo(self, data, error, is_last):  # noqa: N802
            if data is not None:
                data_dict = _as_dict(data)
                result.setdefault("samples_by_security_type", {}).setdefault(
                    str(data_dict.get("security_type")), data_dict
                )
            self._record_result(data, error, is_last)

        def onQueryLatestMarketData(self, data, error, is_last):  # noqa: N802
            self._record_result(data, error, is_last)

        def onQueryLatestIndexData(self, data, error, is_last):  # noqa: N802
            self._record_result(data, error, is_last)

        def onQueryTickersPriceInfo(self, data, error, is_last):  # noqa: N802
            self._record_result(data, error, is_last)

        def onQueryMinuteInfo(self, data, error, is_last):  # noqa: N802
            self._record_result(data, error, is_last)

        def onQueryMinHistoryInfo(self, data, error, is_last):  # noqa: N802
            self._record_result(data, error, is_last)

        def onDepthMarketData(  # noqa: N802
            self,
            data,
            bid1_qty_list,
            bid1_count,
            max_bid1_count,
            ask1_qty_list,
            ask1_count,
            max_ask1_count,
        ):
            if result["sample"] is None:
                result["depth_details"] = {
                    "bid1_qty_list": list(bid1_qty_list),
                    "bid1_count": bid1_count,
                    "max_bid1_count": max_bid1_count,
                    "ask1_qty_list": list(ask1_qty_list),
                    "ask1_count": ask1_count,
                    "max_ask1_count": max_ask1_count,
                }
            self._record_result(data)

        def onIndexData(self, data):  # noqa: N802
            self._record_result(data)

        def onMinuteInfo(self, data):  # noqa: N802
            self._record_result(data)

        def onTickByTick(self, data):  # noqa: N802
            self._record_result(data)

        def onOrderBook(self, data):  # noqa: N802
            self._record_result(data)

        # The SDK emits these subscription acknowledgements in addition to data.
        # They are intentionally no-ops for a manual data probe.
        def onSubMarketData(self, *_args):  # noqa: N802
            pass

        def onUnSubMarketData(self, *_args):  # noqa: N802
            pass

        def onSubscribeAllMarketData(self, *_args):  # noqa: N802
            pass

        def onUnSubscribeAllMarketData(self, *_args):  # noqa: N802
            pass

        def onSubIndexData(self, *_args):  # noqa: N802
            pass

        def onUnSubIndexData(self, *_args):  # noqa: N802
            pass

        def onSubscribeAllIndexData(self, *_args):  # noqa: N802
            pass

        def onUnSubscribeAllIndexData(self, *_args):  # noqa: N802
            pass

        def onSubMinuteInfo(self, *_args):  # noqa: N802
            pass

        def onUnSubMinuteInfo(self, *_args):  # noqa: N802
            pass

        def onSubscribeAllMinuteInfo(self, *_args):  # noqa: N802
            pass

        def onUnSubscribeAllMinuteInfo(self, *_args):  # noqa: N802
            pass

        def onSubTickByTick(self, *_args):  # noqa: N802
            pass

        def onUnSubTickByTick(self, *_args):  # noqa: N802
            pass

        def onSubscribeAllTickByTick(self, *_args):  # noqa: N802
            pass

        def onUnSubscribeAllTickByTick(self, *_args):  # noqa: N802
            pass

        def onSubOrderBook(self, *_args):  # noqa: N802
            pass

        def onUnSubOrderBook(self, *_args):  # noqa: N802
            pass

        def onSubscribeAllOrderBook(self, *_args):  # noqa: N802
            pass

        def onUnSubscribeAllOrderBook(self, *_args):  # noqa: N802
            pass

    api = ManualProbeApi()
    log_dir = Path(sys.prefix) / "emt_quote_logs"
    log_dir.mkdir(exist_ok=True)
    api.createPythonQuoteApi(settings.client_id, str(log_dir), quote_level, 0)
    api.setHeartBeatInterval(5)
    result["sdk_version"] = str(api.getApiVersion())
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

    exchange_id = EXCHANGES[exchange]
    ticker_type = TICKER_TYPES[security_type]
    tickers = [{"ticker": ticker}]
    request = {
        "all-tickers": lambda: api.queryAllTickers(exchange_id),
        "all-tickers-full": lambda: api.queryAllTickersFullInfo(exchange_id),
        "latest": lambda: api.queryLatestInfo(tickers, 1, ticker_type, exchange_id),
        "latest-price": lambda: api.queryTickersPriceInfo(tickers, 1, exchange_id),
        "minute": lambda: api.queryMinuteInfo(tickers, 1, ticker_type, exchange_id),
        "minute-history": lambda: api.queryMinHistoryInfo(
            tickers, 1, date, ticker_type, exchange_id
        ),
        "sub-market": lambda: api.subscribeMarketData(tickers, 1, exchange_id),
        "sub-index": lambda: api.subscribeIndexData(tickers, 1, exchange_id),
        "sub-minute": lambda: api.subscribeMinuteInfo(tickers, 1, exchange_id),
        "sub-all-market": lambda: api.subscribeAllMarketData(exchange_id),
        "sub-all-index": lambda: api.subscribeAllIndexData(exchange_id),
        "sub-all-minute": lambda: api.subscribeAllMinuteInfo(exchange_id),
        "sub-tick-by-tick": lambda: api.subscribeTickByTick(tickers, 1, exchange_id),
        "sub-all-tick-by-tick": lambda: api.subscribeAllTickByTick(exchange_id),
        "sub-order-book": lambda: api.subscribeOrderBook(tickers, 1, exchange_id),
        "sub-all-order-book": lambda: api.subscribeAllOrderBook(exchange_id),
    }[action]
    unsubscribe = {
        "sub-market": lambda: api.unsubscribeMarketData(tickers, 1, exchange_id),
        "sub-index": lambda: api.unsubscribeIndexData(tickers, 1, exchange_id),
        "sub-minute": lambda: api.unsubscribeMinuteInfo(tickers, 1, exchange_id),
        "sub-all-market": lambda: api.unsubscribeAllMarketData(exchange_id),
        "sub-all-index": lambda: api.unsubscribeAllIndexData(exchange_id),
        "sub-all-minute": lambda: api.unsubscribeAllMinuteInfo(exchange_id),
        "sub-tick-by-tick": lambda: api.unsubscribeTickByTick(tickers, 1, exchange_id),
        "sub-all-tick-by-tick": lambda: api.unsubscribeAllTickByTick(exchange_id),
        "sub-order-book": lambda: api.unsubscribeOrderBook(tickers, 1, exchange_id),
        "sub-all-order-book": lambda: api.unsubscribeAllOrderBook(exchange_id),
    }

    try:
        result["request_result"] = request()
        if result["request_result"] != 0:
            return result
        if action in QUERY_ACTIONS:
            if not finished.wait(duration):
                result["errors"].append({"timeout_seconds": duration})
        else:
            time.sleep(duration)
            result["unsubscribe_result"] = unsubscribe[action]()
        return result
    finally:
        api.logout()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run one bounded, read-only EMT L1/L2 API test.")
    parser.add_argument("action", choices=sorted(QUERY_ACTIONS | SUBSCRIPTION_ACTIONS))
    parser.add_argument("--ticker", default="600000")
    parser.add_argument("--exchange", choices=EXCHANGES, default="sh")
    parser.add_argument("--security-type", choices=TICKER_TYPES, default="stock")
    parser.add_argument("--date", type=int, help="history date in yyyyMMdd; required for minute-history")
    parser.add_argument("--duration", type=float, default=15.0, help="seconds to wait or subscribe")
    parser.add_argument("--quote-level", type=int, choices=(1, 2), default=1, help="1=L1, 2=L2")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int)
    parser.add_argument("--env-file", type=Path, default=Path(__file__).with_name(".env"))
    args = parser.parse_args(argv)

    if not 1 <= args.duration <= 60:
        parser.error("--duration must be in 1..60")
    if args.action.startswith("sub-all-") and args.duration > 10:
        parser.error("all-market subscriptions are capped at 10 seconds per manual run")
    if args.action in L2_ACTIONS and args.quote_level != 2:
        parser.error("L2 actions require --quote-level 2")
    if args.action == "minute-history" and args.date is None:
        parser.error("minute-history requires --date in yyyyMMdd format")
    if args.date is not None:
        try:
            datetime.strptime(str(args.date), "%Y%m%d")
        except ValueError:
            parser.error("--date must be a valid date in yyyyMMdd format")

    try:
        load_dotenv(args.env_file)
        settings = QuoteConnectionSettings.from_env()
        if args.host is not None or args.port is not None:
            settings = replace(
                settings,
                host=args.host or settings.host,
                port=args.port if args.port is not None else settings.port,
            )
        result = run_action(
            settings,
            args.action,
            args.ticker,
            args.exchange,
            args.security_type,
            args.date,
            args.duration,
            args.quote_level,
        )
    except (KeyError, RuntimeError, ValueError) as exc:
        print(f"EMT manual probe failed: {exc}")
        return 2

    if result["sample"] is not None:
        result["sample_keys"] = list(result["sample"])
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return 0 if not result["errors"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
