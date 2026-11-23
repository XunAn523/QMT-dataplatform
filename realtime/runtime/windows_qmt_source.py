"""Windows CPython 3.11 entry point for the single real QMT SDK source.

The process owns no WAL or derived state.  It acquires the persistent source
lease before the real binding is imported, and publishes bounded raw facts to
the WSL data plane through the existing nonpersistent ZeroMQ live wire.
"""

from __future__ import annotations

import argparse
import ipaddress
import os
import signal
import socket
import sys
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from urllib.parse import urlsplit

from realtime.control_plane import (
    PostgresControlPlaneStore,
    SourceOwnerLeaseController,
    psycopg_connection_factory,
)
from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.runtime.role_service import (
    RoleServiceError,
    _run_controlled_qmt_binding,
)
from realtime.runtime.zmq_live_bus import ZmqLivePublisher


ENABLE_MARKER_CONTENT = "ENABLE_QMT_WINDOWS_SOURCE_V1"


class WindowsQmtSourceError(RuntimeError):
    """The Windows-only QMT source is not safe to start."""


@dataclass(frozen=True)
class WindowsQmtSourceConfig:
    bind_endpoint: str
    high_watermark: int
    shard_count: int
    control_plane_dsn_file: Path
    enable_marker: Path

    @classmethod
    def from_environment(cls) -> "WindowsQmtSourceConfig":
        _validate_binding_environment()
        bind_endpoint = _required_env("DATA_PLATFORM_QMT_WINDOWS_BIND_ENDPOINT")
        _validate_loopback_bind_endpoint(bind_endpoint)
        dsn_file = _absolute_file_env("DATA_PLATFORM_QMT_CONTROL_PLANE_DSN_FILE")
        marker = _absolute_file_env("DATA_PLATFORM_QMT_WINDOWS_ENABLE_MARKER")
        try:
            marker_value = marker.read_text(encoding="utf-8").strip()
        except OSError as error:
            raise WindowsQmtSourceError("QMT Windows enable marker cannot be read") from error
        if marker_value != ENABLE_MARKER_CONTENT:
            raise WindowsQmtSourceError("QMT Windows enable marker is not approved")
        return cls(
            bind_endpoint=bind_endpoint,
            high_watermark=_positive_int_env(
                "DATA_PLATFORM_REALTIME_LIVE_HIGH_WATERMARK", 65_536, 1_048_576
            ),
            shard_count=_positive_int_env(
                "DATA_PLATFORM_REALTIME_SHARD_COUNT", 1, 256
            ),
            control_plane_dsn_file=dsn_file,
            enable_marker=marker,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = WindowsQmtSourceConfig.from_environment()
        dsn = _read_secret_text(config.control_plane_dsn_file)
        if args.check:
            print("QMT_WINDOWS_SOURCE_CONFIG=PASS")
            return 0
        stop_event = Event()
        _install_signal_handlers(stop_event)
        store = PostgresControlPlaneStore(psycopg_connection_factory(dsn))
        controller = SourceOwnerLeaseController(
            store=store,
            source_id="qmt",
            source_profile_ref=_required_env("DATA_PLATFORM_QMT_PROFILE_ID"),
            owner_instance_id=(
                os.environ.get("DATA_PLATFORM_QMT_OWNER_INSTANCE_ID", "").strip()
                or f"windows:{os.getpid()}"
            ),
            lease_duration_ns=(
                _positive_int_env(
                    "DATA_PLATFORM_QMT_OWNER_LEASE_SECONDS", 15, 300
                )
                * 1_000_000_000
            ),
        )
        with ZmqLivePublisher(
            config.bind_endpoint,
            high_watermark=config.high_watermark,
            producer_replica_id="qmt-windows-source",
        ) as publisher:
            output = QmtSourceLivePublisher(
                publisher,
                shard_count=config.shard_count,
            )
            _run_controlled_qmt_binding(
                output,
                stop_event,
                controller=controller,
                module_loader=__import_module,
            )
        return 0
    except (OSError, RoleServiceError, RuntimeError) as error:
        print(f"QMT Windows source failed: {error}", file=sys.stderr)
        return 1
    except Exception as error:  # pragma: no cover - vendor/database deployment errors.
        print(
            f"QMT Windows source failed closed: {type(error).__name__}",
            file=sys.stderr,
        )
        return 1


def __import_module(name: str) -> object:
    # Keep the import at this explicit boundary so the shared owner controller
    # remains the only code allowed to cross into the real binding module.
    import importlib

    return importlib.import_module(name)


def _validate_binding_environment() -> None:
    module = _required_env("DATA_PLATFORM_QMT_BINDING_MODULE")
    if module != "realtime.providers.qmt.real_binding":
        raise WindowsQmtSourceError("Windows source requires the approved real binding")
    for name in (
        "DATA_PLATFORM_QMT_PROFILE_ID",
        "DATA_PLATFORM_QMT_SDK_RELEASE",
        "DATA_PLATFORM_QMT_FIELD_REVISION",
        "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256",
    ):
        _required_env(name)
    for name in (
        "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH",
        "DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES",
    ):
        _absolute_path_env(name)
    digest = _required_env("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256")
    if len(digest) != 64 or any(char not in "0123456789abcdefABCDEF" for char in digest):
        raise WindowsQmtSourceError("QMT subscription manifest SHA-256 is invalid")
    if sys.version_info[:2] != (3, 11):
        raise WindowsQmtSourceError("real QMT Windows source requires CPython 3.11")


def _validate_loopback_bind_endpoint(endpoint: str) -> None:
    parsed = urlsplit(endpoint)
    if parsed.scheme != "tcp" or parsed.path or parsed.query or parsed.fragment:
        raise WindowsQmtSourceError("QMT Windows bind endpoint must be tcp://host:port")
    host = parsed.hostname
    try:
        address = ipaddress.ip_address(host or "")
    except ValueError as error:
        raise WindowsQmtSourceError(
            "QMT Windows bind endpoint must use a numeric local interface"
        ) from error
    wildcard = address.is_unspecified
    if not wildcard and not address.is_loopback and address not in _local_addresses():
        raise WindowsQmtSourceError("QMT Windows bind endpoint must use a local interface")
    try:
        port = parsed.port
    except ValueError as error:
        raise WindowsQmtSourceError("QMT Windows bind endpoint port is invalid") from error
    if port is None or not 1 <= port <= 65_535:
        raise WindowsQmtSourceError("QMT Windows bind endpoint port is invalid")


def _local_addresses() -> set[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    addresses: set[ipaddress.IPv4Address | ipaddress.IPv6Address] = set()
    try:
        resolved = socket.getaddrinfo(socket.gethostname(), None)
    except OSError as error:
        raise WindowsQmtSourceError("Windows local interfaces cannot be resolved") from error
    for item in resolved:
        raw = item[4][0].split("%", 1)[0]
        try:
            addresses.add(ipaddress.ip_address(raw))
        except ValueError:
            continue
    return addresses


def _absolute_path_env(name: str) -> Path:
    path = Path(_required_env(name))
    if not path.is_absolute():
        raise WindowsQmtSourceError(f"{name} must be an absolute path")
    return path


def _absolute_file_env(name: str) -> Path:
    path = _absolute_path_env(name)
    if not path.is_file():
        raise WindowsQmtSourceError(f"{name} must name an existing file")
    return path.resolve()


def _read_secret_text(path: Path) -> str:
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError as error:
        raise WindowsQmtSourceError("control-plane DSN cannot be read") from error
    if not value or "\x00" in value or "\n" in value or "\r" in value:
        raise WindowsQmtSourceError("control-plane DSN file is invalid")
    return value


def _required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise WindowsQmtSourceError(f"{name} is required")
    return value


def _positive_int_env(name: str, default: int, maximum: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError as error:
        raise WindowsQmtSourceError(f"{name} must be an integer") from error
    if value <= 0 or value > maximum:
        raise WindowsQmtSourceError(f"{name} is outside the approved bound")
    return value


def _install_signal_handlers(stop_event: Event) -> None:
    for signal_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        signum = getattr(signal, signal_name, None)
        if signum is not None:
            signal.signal(signum, lambda *_: stop_event.set())


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "ENABLE_MARKER_CONTENT",
    "WindowsQmtSourceConfig",
    "WindowsQmtSourceError",
    "main",
]
