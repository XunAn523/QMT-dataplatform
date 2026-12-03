"""Validate a standalone profile or run one loopback QMT application."""

import argparse
import json
import os
import socket
import subprocess
from concurrent.futures import Future
from threading import Thread

import uvicorn

from .app import application
from .config import load, native_binary
from .runtime import Standalone


def check_binaries(config):
    values = {}
    names = ["qmt-l1-replay", "qmt-l2-replay", "qmt-standalone-gateway"]
    if config.get("local_delivery", {}).get("enabled"):
        names.append("qmt-l2-local-service")
        if not (config["native_bin"] / "qmt-source-gate.dll").is_file():
            raise ValueError("missing native source gate library")
    for name in names:
        path = native_binary(config, name)
        if not path.is_file():
            raise ValueError(f"missing standalone binary {name}")
        if name != "qmt-standalone-gateway":
            values[name] = json.loads(subprocess.check_output([path, "--version"], timeout=10))
    if len({value["source_hash"] for value in values.values()}) != 1:
        raise ValueError("native engines come from different source builds")
    return values


def serve(config, *, on_open=None, stop=None):
    credentials = os.environ.get("QMT_STANDALONE_CH_USER"), os.environ.get("QMT_STANDALONE_CH_PASSWORD")
    if credentials[0] is None or credentials[1] is None:
        raise ValueError("explicit standalone ClickHouse credentials required")
    app = application(Standalone(config, credentials,storage_dsn=os.environ.get('QMT_STANDALONE_PG_DSN')),
                      os.environ.get("QMT_STANDALONE_BEARER"))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as upstream:
        if os.name == "nt":
            upstream.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        upstream.bind(("127.0.0.1", 0))
        upstream.listen(128)
        server = uvicorn.Server(uvicorn.Config(
            app, host="127.0.0.1", proxy_headers=False, access_log=False,
            ws_max_size=8192, ws_max_queue=4, timeout_keep_alive=3, timeout_graceful_shutdown=20,
        ))
        with subprocess.Popen([
            native_binary(config, "qmt-standalone-gateway"), str(config["port"]),
            str(upstream.getsockname()[1]), str(config["max_connections"] + 16), "3",
        ], stdout=subprocess.PIPE) as edge:
            opened = Future()
            Thread(target=lambda: opened.set_result(edge.stdout.readline(16)), daemon=True).start()
            try:
                line = opened.result(timeout=10)
                port = int(line)
                if not 1024 <= port <= 65535:
                    raise RuntimeError("gateway did not return a loopback port")
                print(json.dumps({"mode": config["source"]["kind"], "url": f"http://127.0.0.1:{port}"}),
                      flush=True)
                if on_open is not None:
                    on_open(port)

                def keep_edge_alive():
                    edge.wait()
                    server.should_exit = True

                Thread(target=keep_edge_alive, daemon=True).start()
                if stop is not None:
                    def request_shutdown():
                        stop.wait()
                        server.should_exit = True
                    Thread(target=request_shutdown, daemon=True).start()
                server.run(sockets=[upstream])
                if edge.poll() is not None or not server.started:
                    raise RuntimeError("standalone did not stay started")
            finally:
                if edge.poll() is None:
                    edge.terminate()
                    edge.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "serve"))
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    cfg = load(args.config)
    builds = check_binaries(cfg)
    if args.action == "check":
        print(json.dumps(dict(status="PASS", source=cfg["source"]["kind"], builds=builds)))
    else:
        serve(cfg)


if __name__ == "__main__":
    main()
