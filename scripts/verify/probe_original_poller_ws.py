"""Read-only four-route Poller WS contract probe; no SDK or credentials."""

from __future__ import annotations

import argparse
import json
from concurrent.futures import ThreadPoolExecutor

from websockets.sync.client import connect


ROUTES = (
    ("/ws/quote", "quote_snapshot"),
    ("/ws/poller/l2/quote", "l2_snapshot"),
    ("/ws/poller/l2/order", "subscribed"),
    ("/ws/poller/l2/transaction", "subscribed"),
)


def _probe(host: str, port: int, symbol: str, route: str, expected: str, strict: bool = False) -> str:
    with connect(
        f"ws://{host}:{port}{route}?symbols={symbol}",
        proxy=None,
        open_timeout=5,
        close_timeout=2,
    ) as websocket:
        payload = json.loads(websocket.recv(timeout=5))
        if payload.get("type") != expected:
            raise RuntimeError(f"{route}: expected {expected} first frame")
        if expected != "subscribed" and not isinstance(payload.get("data"), dict):
            raise RuntimeError(f"{route}: missing snapshot data map")
        if strict:
            if expected == "subscribed":
                assert payload["history_replay"] is False and isinstance(payload["server_ts_ns"], int)
                assert "server_send_ts_ns" not in payload
            elif expected == "quote_snapshot":
                quote = payload["data"][symbol]
                assert quote["contract_version"] == "selected_quote.v1"
                assert {"schema_version", "selection_seq", "freshness_ttl_ms", "book_fresh", "price_fresh"} <= set(quote)
            else:
                assert payload[symbol] == payload["data"][symbol]
                entry = payload["data"][symbol]
                if entry["selected_source"] == "L2":
                    assert entry["records"][-1] == entry["orderbook"]
                    assert {"callback_id", "native_callback_seq", "period_callback_seq", "symbol_period_seq"} <= set(entry)
    return route


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--symbol", default="688008.SH")
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()
    with ThreadPoolExecutor(max_workers=len(ROUTES)) as pool:
        paths = list(pool.map(
            lambda item: _probe(args.host, args.port, args.symbol, *item, strict=args.strict), ROUTES
        ))
    print("ORIGINAL_POLLER_WS=PASS")
    print("PATHS=" + ",".join(paths))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
