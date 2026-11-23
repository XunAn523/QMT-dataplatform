"""Probe the retained fitted Unix-socket WebSocket contract without leaking credentials."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def probe(*, socket_path: Path, token_file: Path, symbol: str) -> None:
    from websockets.sync.client import unix_connect

    token = token_file.read_text(encoding="utf-8").strip()
    if not token:
        raise RuntimeError("fitted token is empty")
    connection = unix_connect(
        str(socket_path),
        uri="ws://localhost/ws/m1/l2/fitted-tick",
        open_timeout=2,
        close_timeout=1,
        max_size=2 * 1024 * 1024,
        ping_interval=None,
    )
    try:
        connection.send(
            json.dumps(
                {
                    "type": "HELLO",
                    "contract_version": "m1_l2_fitted_ws.v1",
                    "consumer_id": "fitted-ha-readiness",
                    "auth_token": token,
                    "symbols": [symbol],
                    "mode": "delta",
                    "encoding": "json",
                },
                separators=(",", ":"),
            )
        )
        welcome = json.loads(connection.recv(timeout=3))
        if (
            welcome.get("type") != "WELCOME"
            or welcome.get("contract_version") != "m1_l2_fitted_ws.v1"
            or welcome.get("granted_symbols") != [symbol]
        ):
            raise RuntimeError("fitted WebSocket handshake contract changed")
    finally:
        connection.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--symbol", required=True)
    args = parser.parse_args()
    probe(socket_path=args.socket, token_file=args.token_file, symbol=args.symbol)
    print("FITTED_SOCKET_PROBE=PASS")
    print(f"SOCKET={args.socket}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
