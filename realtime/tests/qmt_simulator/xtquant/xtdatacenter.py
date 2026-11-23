from __future__ import annotations

from ._state import STATE


def set_token(token: str) -> None:
    STATE.token_set = bool(token)
    STATE.calls.append(("set_token", ("<redacted>",)))


def set_index_mirror_enabled(enable: bool) -> None:
    STATE.index_mirror_enabled = bool(enable)
    STATE.calls.append(("set_index_mirror_enabled", (bool(enable),)))


def init(start_local_service: bool = True) -> None:
    STATE.initialized = True
    STATE.calls.append(("init", (start_local_service,)))


def listen(ip: str = "127.0.0.1", port: object = (58620, 58650)) -> tuple[str, int]:
    if not STATE.initialized:
        raise RuntimeError("xtdatacenter.listen requires init")
    selected = int(port[0]) if isinstance(port, tuple) else int(port)
    STATE.listening = True
    STATE.listen_port = selected
    STATE.calls.append(("listen", (ip, port)))
    return ip, selected


def shutdown() -> None:
    STATE.calls.append(("shutdown", ()))
    STATE.connected = False
    STATE.listening = False
    STATE.initialized = False
    STATE.stop.set()
