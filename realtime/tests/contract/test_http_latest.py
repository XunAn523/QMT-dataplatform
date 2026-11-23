import asyncio
import sys
from types import SimpleNamespace
import pytest
from realtime.legacy_compat.http_latest import http_latest_receiver


def test_receiver_default_off(monkeypatch):
    monkeypatch.delenv("DATA_PLATFORM_HTTP_LATEST_SOCKET", raising=False)
    async def check():
        async with http_latest_receiver(): pass
    asyncio.run(check())


def test_receiver_requires_matching_explicit_path(monkeypatch):
    monkeypatch.setenv("DATA_PLATFORM_HTTP_LATEST_SOCKET", "/run/a.sock")
    monkeypatch.setenv("QMT_LATEST_FRAME_SOCKET", "/run/b.sock")
    async def check():
        async with http_latest_receiver(): pytest.fail("no start")
    with pytest.raises(ValueError): asyncio.run(check())


@pytest.mark.parametrize("existing", [False, True])
def test_owned_receiver_cleanup_and_refuses_existing_socket(monkeypatch, tmp_path, existing):
    path = tmp_path / "latest.sock"
    monkeypatch.setenv("DATA_PLATFORM_HTTP_LATEST_SOCKET", str(path))
    monkeypatch.setenv("QMT_LATEST_FRAME_SOCKET", str(path))
    monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(LOCK_EX=1, LOCK_NB=2, flock=lambda *a: None))
    from quant.api.quote_latest_hub import quote_latest_hub
    events = []
    async def start():
        events.append("start")
        path.touch()
    async def stop():
        events.append("stop")
        path.unlink()
    monkeypatch.setattr(quote_latest_hub, "start", start)
    monkeypatch.setattr(quote_latest_hub, "stop", stop)
    if existing: path.touch()
    async def check():
        async with http_latest_receiver():
            raise LookupError("application shutdown")
    with pytest.raises(RuntimeError if existing else LookupError): asyncio.run(check())
    assert events == ([] if existing else ["start", "stop"])
    assert path.exists() == existing
