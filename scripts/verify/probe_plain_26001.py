"""Read-only, credential-free contract smoke test for the private 26001 entry."""

from __future__ import annotations

import json
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from websockets.sync.client import connect


HOST = "192.168.251.1:26001"
SYMBOL = "688008.SH"


def _ws_probe(item: tuple[str, dict[str, object] | None]) -> str:
    path, subscription = item
    with connect(f"ws://{HOST}{path}", proxy=None, open_timeout=5, close_timeout=2) as ws:
        if subscription is not None:
            ws.send(json.dumps(subscription))
            reply = json.loads(ws.recv(timeout=5))
            if reply.get("event_type") != "control.subscribed":
                raise RuntimeError(f"{path} did not acknowledge its subscription")
        elif path.endswith("/order") or path.endswith("/transaction"):
            reply = json.loads(ws.recv(timeout=5))
            if reply.get("type") != "subscribed":
                raise RuntimeError(f"{path} did not acknowledge its subscription")
    return path


def main() -> int:
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for path in ("/ready", "/openapi.json"):
        with http.open(f"http://{HOST}{path}", timeout=5) as response:
            if response.status != 200:
                raise RuntimeError(f"{path} is not ready")
    base = {"op": "subscribe", "source_id": "qmt", "symbols": [SYMBOL]}
    requests = [
        ("/ws/raw", {**base, "stream": "raw", "feeds": ["l2_quote"], "encoding": "binary"}),
        ("/ws/l2-book", {**base, "stream": "l2-book", "depth": 10}),
        ("/ws/bars", {**base, "stream": "bars", "periods": ["1m"]}),
        (f"/ws/poller/l2/quote?symbols={SYMBOL}", None),
        (f"/ws/poller/l2/order?symbols={SYMBOL}", None),
        (f"/ws/poller/l2/transaction?symbols={SYMBOL}", None),
    ]
    with ThreadPoolExecutor(max_workers=len(requests)) as pool:
        paths = list(pool.map(_ws_probe, requests))
    print("PLAIN_26001_CONTRACT=PASS")
    print("WS_PATHS=" + ",".join(paths))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
