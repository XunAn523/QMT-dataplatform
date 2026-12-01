"""Classify the frozen discovery inventory against mounted standalone routes."""

import csv
from pathlib import Path
from types import SimpleNamespace

from realtime.split_runtime.gateway import GatewayPool
from realtime.standalone.app import application

ROOT = Path(__file__).resolve().parents[3]


def write_inventory(output):
    runtime = SimpleNamespace(cfg=dict(l1_symbols=("600900.SH",), l2_symbols=("600900.SH",),
                                       max_connections=2), pool=GatewayPool(), clock=lambda: 0)
    app = application(runtime, "fixture-inventory-0000")
    legacy = next(route.app for route in app.routes if getattr(route, "path", None) == "")
    http = {}
    for service, classification in ((app, "standalone"), (legacy, "legacy_mounted")):
        for path, methods in service.openapi()["paths"].items():
            for method in methods:
                http.setdefault((method, path), classification)
    websockets = {}
    for service, classification in ((app, "standalone"), (legacy, "legacy_mounted")):
        for route in service.routes:
            if route.__class__.__name__ in ("WebSocketRoute", "APIWebSocketRoute"):
                websockets.setdefault(route.path, classification)
    counts = {}
    with (ROOT / "verification/native/legacy_inventory.csv").open(encoding="utf-8", newline="") as source, \
         output.open("w", encoding="utf-8", newline="") as results:
        reader = csv.DictReader(source)
        writer = csv.DictWriter(results, fieldnames=[*reader.fieldnames, "p5_disposition", "p5_evidence"])
        writer.writeheader()
        for item in reader:
            kind, endpoint, path = (item[key] for key in ("kind", "endpoint_or_entry", "source"))
            if not (ROOT / path).exists():
                raise ValueError("frozen inventory source missing " + path)
            if "/tests/" in "/" + path or path.startswith("tests/"):
                disposition, evidence = "retained_test", "checkout"
            elif kind == "websocket" and endpoint in websockets:
                disposition, evidence = websockets[endpoint], "mount_and_protocol_tests"
            elif (kind, endpoint) in http:
                disposition, evidence = http[kind, endpoint], "mounted_route_table"
            else:
                disposition, evidence = "retained_external_entry", "checkout"
            counts[disposition] = counts.get(disposition, 0) + 1
            writer.writerow(dict(item, p5_disposition=disposition, p5_evidence=evidence))
    mandatory = ("/ws/quote", "/ws/poller/l1/quote", "/ws/poller/l2/quote", "/ws/poller/l2/order",
                 "/ws/poller/l2/transaction", "/ws/l2-book", "/ws/l2/book", "/ws/bars", "/ws/dashboard",
                 "/ws/intraday", "/ws/factor")
    if not all(path in websockets for path in mandatory):
        raise ValueError("required mounted WS route missing")
    return {"counts": counts, "websockets": websockets,
            "http_paths": {mode: sum(value == mode for value in http.values())
                           for mode in ("standalone", "legacy_mounted")}}
