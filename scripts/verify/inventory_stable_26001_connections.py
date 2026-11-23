from __future__ import annotations

import argparse
import ipaddress
import json
import re
import subprocess
from dataclasses import asdict, dataclass


_PID = re.compile(r"pid=(\d+)")
_PROGRAM = re.compile(r'users:\(\(\"([^\"]+)\"')


@dataclass(frozen=True)
class StableConnection:
    state: str
    local_endpoint: str
    peer_endpoint: str
    direction: str
    loopback_consumer: bool
    pid: int | None
    program: str | None


def parse_ss_connections(text: str, *, port: int = 26001) -> tuple[StableConnection, ...]:
    parsed: list[StableConnection] = []
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 4:
            continue
        has_state = not fields[0].isdigit()
        if has_state:
            state, local, peer = fields[0], fields[3], fields[4]
            details = " ".join(fields[5:])
        else:
            state, local, peer = "ESTAB", fields[2], fields[3]
            details = " ".join(fields[4:])
        local_host, local_port = _endpoint(local)
        peer_host, peer_port = _endpoint(peer)
        if local_port == port:
            direction = "incoming"
            consumer_host = peer_host
        elif peer_port == port:
            direction = "outgoing"
            consumer_host = local_host
        else:
            continue
        pid_match = _PID.search(details)
        program_match = _PROGRAM.search(details)
        parsed.append(
            StableConnection(
                state=state,
                local_endpoint=local,
                peer_endpoint=peer,
                direction=direction,
                loopback_consumer=_is_loopback(consumer_host),
                pid=int(pid_match.group(1)) if pid_match else None,
                program=program_match.group(1) if program_match else None,
            )
        )
    return tuple(parsed)


def build_report(text: str, *, port: int = 26001) -> dict[str, object]:
    observed = parse_ss_connections(text, port=port)
    deduplicated: dict[tuple[str, str], StableConnection] = {}
    for item in observed:
        key = tuple(sorted((item.local_endpoint, item.peer_endpoint)))
        previous = deduplicated.get(key)
        if previous is None or (
            item.loopback_consumer
            and item.direction == "outgoing"
            and previous.direction == "incoming"
        ):
            # Linux exposes both halves of a loopback TCP pair.  Prefer the
            # outgoing half because its PID/program identifies the consumer.
            deduplicated[key] = item
    connections = tuple(deduplicated.values())
    established = tuple(item for item in connections if item.state == "ESTAB")
    loopback = sum(item.loopback_consumer for item in established)
    return {
        "version": "stable_26001_connection_inventory.v1",
        "port": port,
        "established_total": len(established),
        "loopback_consumer_total": loopback,
        "remote_consumer_total": len(established) - loopback,
        "zero_socket_loss_listener_replacement_allowed": len(established) == 0,
        "connections": [asdict(item) for item in connections],
    }


def _endpoint(value: str) -> tuple[str, int | None]:
    host, separator, port_text = value.rpartition(":")
    if not separator:
        return value, None
    host = host.strip("[]")
    try:
        return host, int(port_text)
    except ValueError:
        return host, None


def _is_loopback(value: str) -> bool:
    try:
        return ipaddress.ip_address(value.split("%", 1)[0]).is_loopback
    except ValueError:
        return value in {"localhost", "*"}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=26001)
    args = parser.parse_args()
    completed = subprocess.run(
        ["ss", "-Htnp", "state", "established"],
        check=True,
        capture_output=True,
        text=True,
    )
    print(json.dumps(build_report(completed.stdout, port=args.port), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
