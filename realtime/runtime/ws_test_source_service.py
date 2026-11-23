"""Linux WS replacement source for Stage 7; mutually exclusive with QMT SDK."""

from __future__ import annotations

import os
import signal
import time
from pathlib import Path
from uuid import uuid4

import uvicorn

from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.providers import QmtCallbackAdapter, WsTestSourceRegistry
from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.runtime.zmq_live_bus import ZmqLivePublisher
from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog
from realtime.ws_gateway import create_app


def _catalog() -> SourceCatalog:
    return SourceCatalog(
        (
            SourceCapability(
                source_id="qmt",
                enabled=True,
                feeds=frozenset(FeedKind),
                max_depth=10,
                bar_input_feed=FeedKind.L2_TRANSACTION,
            ),
        )
    )


def _token() -> str:
    directory = os.environ.get("CREDENTIALS_DIRECTORY")
    if directory:
        path = (Path(directory) / "ws-test-source-token").resolve()
        if path.parent != Path(directory).resolve():
            raise RuntimeError("WS test source credential path is invalid")
        value = path.read_text(encoding="utf-8").strip()
    else:
        value = os.environ.get("DATA_PLATFORM_REALTIME_TEST_SOURCE_TOKEN", "")
    if len(value) < 32:
        raise RuntimeError("WS test source token must contain at least 32 characters")
    return value


def main() -> None:
    if os.environ.get("DATA_PLATFORM_QMT_BINDING_MODULE"):
        raise RuntimeError("WS replacement source refuses any QMT binding configuration")
    endpoint = os.environ.get(
        "DATA_PLATFORM_REALTIME_LIVE_RAW_ENDPOINT",
        "ipc:///run/data-platform-realtime-raw.ipc",
    )
    publisher = ZmqLivePublisher(
        endpoint,
        high_watermark=int(
            os.environ.get("DATA_PLATFORM_REALTIME_LIVE_HIGH_WATERMARK", "65536")
        ),
        producer_replica_id="qmt-ws-replacement",
    )
    adapter = QmtCallbackAdapter(bridge=QmtSourceLivePublisher(publisher))
    session = adapter.activate_session(
        source_session_id=os.environ.get(
            "DATA_PLATFORM_REALTIME_TEST_SOURCE_SESSION",
            f"stage7-ws-{uuid4().hex}",
        ),
        source_generation=int(
            os.environ.get(
                "DATA_PLATFORM_REALTIME_TEST_SOURCE_GENERATION",
                str(time.time_ns()),
            )
        ),
        source_sdk_release="ws-source-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    registry = WsTestSourceRegistry(
        adapters={"qmt": adapter}, authorization_token=_token()
    )
    app = create_app(
        RealtimeService(catalog=_catalog()),
        test_source_registry=registry,
        runtime_mode=RuntimeMode.REPLAY,
    )
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host=os.environ.get("DATA_PLATFORM_REALTIME_TEST_SOURCE_HOST", "127.0.0.1"),
            port=int(os.environ.get("DATA_PLATFORM_REALTIME_TEST_SOURCE_PORT", "8875")),
            access_log=False,
        )
    )
    signal.signal(signal.SIGTERM, lambda *_: setattr(server, "should_exit", True))
    signal.signal(signal.SIGINT, lambda *_: setattr(server, "should_exit", True))
    try:
        server.run()
    finally:
        if adapter.session is not None:
            adapter.deactivate_session(source_session_id=session.source_session_id)
        publisher.close()


if __name__ == "__main__":
    main()
