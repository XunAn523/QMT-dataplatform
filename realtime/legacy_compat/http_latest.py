"""Opt-in, exclusively owned latest receiver for the retained HTTP API only."""
from contextlib import asynccontextmanager
import os
from pathlib import Path


@asynccontextmanager
async def http_latest_receiver():
    path = os.environ.get("DATA_PLATFORM_HTTP_LATEST_SOCKET", "")
    if not path:
        yield  # Existing API candidates must not steal any legacy sockets.
        return
    if not Path(path).is_absolute() or path != os.environ.get("QMT_LATEST_FRAME_SOCKET"):
        raise ValueError("HTTP latest requires an explicit matching absolute socket")
    import fcntl
    from quant.api.quote_latest_hub import quote_latest_hub as hub
    # RuntimeDirectory is per API replica. Never unlink a pre-existing receiver,
    # even if it might be a stale socket: fail closed for operator inspection.
    with open(path + ".owner.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if os.path.lexists(path):
            raise RuntimeError("HTTP latest socket already exists; refusing takeover")
        await hub.start()
        try:
            os.chmod(path, 0o660)
            yield
        finally:
            await hub.stop()
