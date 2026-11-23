"""Linux process entry point for the isolated QMT realtime data-plane roles."""

from __future__ import annotations

import argparse
import importlib
import os
import signal
import socket
import sys
import time
from dataclasses import asdict, is_dataclass
from pathlib import Path
from threading import Event, Thread, active_count
from typing import Callable, Mapping, Protocol
from uuid import UUID

from realtime.control_plane import (
    ControlPlaneError,
    PostgresControlPlaneStore,
    SourceOwnerLeaseController,
    psycopg_connection_factory,
)
from realtime.providers.qmt import QmtOwnerActivation

from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.runtime.fact_codec import FactCodecError
from realtime.runtime.async_persistence import (
    AsyncGatewayAuditSink,
    AsyncRawJournal,
)
from realtime.runtime.data_plane_observability import (
    ProcessObservation,
    collect_data_plane_health,
    render_prometheus,
)
from realtime.runtime.ipc import DurableIpcBus, IpcBackpressure
from realtime.runtime.ipc_stages import GatewayIpcWorker, QmtSourceIpcPublisher
from realtime.runtime.live_stages import BarLiveWorker, CHECKPOINT_MAX_JSON_PAYLOAD_BYTES, GatewayLiveWorker, L2LiveWorker, LiveStageError, QmtSourceLivePublisher
from realtime.runtime.live_metrics import (
    LiveMetricsHttpServer,
    LiveMetricsRegistry,
    LiveMetricsReporter,
)
from realtime.runtime.hot_path_gc import HotPathGcGuard
from realtime.runtime.worker_latency import SlowEventFile
from realtime.runtime.hotpath_runtime import worker_timing, gateway_timing, numeric_metrics, persist_snapshot, configure_worker_attribution
from contextlib import nullcontext
from realtime.runtime.zmq_live_bus import (
    ZmqLiveBusError,
    ZmqLivePublisher,
    ZmqLiveSubscriber,
)
from realtime.runtime.source_control_runner import run_source_control
from realtime.runtime.topology import QMT_IPC_TOPICS, RealtimeRole
from realtime.streaming.bars import BarBuilder
from realtime.streaming.catalog import SourceCapability, SourceCatalog
from realtime.streaming.contracts import FeedKind, SourceActivationReason
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.raw_journal import JsonlRawWal, RawJournalError, StoredRawFact
from realtime.streaming.service import RealtimeService
from realtime.streaming.trading_calendar import (
    TradingSessionCalendar,
    load_trading_calendar_manifest,
)
from realtime.ws_gateway.app import create_app
from realtime.ws_gateway.audit import JsonlGatewayAuditSink
from realtime.ws_gateway.security import (
    PublicWsSecurityPolicy,
    TrustedIntranetIdentityProvider,
)
from realtime.legacy_compat import LegacyCompatibilityConfig, create_legacy_candidate_app
from realtime.legacy_compat.fitted_socket import FittedSocketConfig, create_fitted_socket_app


CALENDAR_MARKET_KEY = "CN_A"
TRUSTED_INTRANET_ACCESS_MODE = "trusted-intranet"


class RoleServiceError(RuntimeError):
    """A role cannot start with the supplied immutable deployment configuration."""


class QmtBinding(Protocol):
    def run(self, *, stop_event: Event) -> None: ...


class _Pump(Protocol):
    def pump(self, *, max_messages: int) -> object: ...


class _LivePump(Protocol):
    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> object: ...


class _WatermarkPump(_Pump, Protocol):
    def advance_watermark(self, *, source_id: str, watermark_ns: int) -> int: ...


class _LiveWatermarkPump(_LivePump, Protocol):
    def advance_watermark(self, *, source_id: str, watermark_ns: int) -> int: ...


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role", required=True, choices=[role.value for role in RealtimeRole])
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    role = RealtimeRole(args.role)
    if role not in {RealtimeRole.QMT_SOURCE, RealtimeRole.LEGACY_GATEWAY, RealtimeRole.METRICS_WORKER}:
        print("role retired with cold persistence: " + role.value, file=sys.stderr)
        return 2
    try:
        config = _Config.from_environment()
        if args.check:
            _validate_role_config(role, config)
            return 0
    except RoleServiceError as error:
        print(f"realtime role configuration failed: {error}", file=sys.stderr)
        return 1
    stop_event = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())
    _notify("STATUS=starting")
    try:
        _run_role(role, config, stop_event)
    except (
        RoleServiceError,
        IpcBackpressure,
        FactCodecError,
        LiveStageError,
        ZmqLiveBusError,
        ControlPlaneError,
    ) as error:
        _notify("STATUS=failed")
        print(f"realtime role failed: {error}", file=sys.stderr)
        return 1
    return 0


class _Config:
    def __init__(
        self,
        *,
        ipc_root: Path,
        wal_root: Path,
        archive_root: Path,
        l2_root: Path,
        bar_root: Path,
        calendar_path: Path,
        calendar_sha256: str,
        batch_size: int,
        async_persistence_capacity: int,
        data_transport: str,
        live_raw_endpoint: str,
        live_checkpoint_endpoint: str,
        live_l2_endpoint: str,
        live_bar_endpoint: str,
        live_metrics_endpoint: str,
        live_high_watermark: int,
        shard_count: int,
        shard_index: int,
        replica_count: int,
        replica_index: int,
        l2_max_symbols: int,
        l2_max_generations_per_symbol: int,
        l2_max_book_levels_per_side: int,
        recovery_tail_records: int,
        bar_max_active_bars: int,
        bar_max_symbols: int,
        bar_max_generations_per_symbol: int,
        checkpoint_offset_root: Path,
    ) -> None:
        self.ipc_root = ipc_root
        self.wal_root = wal_root
        self.archive_root = archive_root
        self.l2_root = l2_root
        self.bar_root = bar_root
        self.calendar_path = calendar_path
        self.calendar_sha256 = calendar_sha256
        self.batch_size = batch_size
        self.async_persistence_capacity = async_persistence_capacity
        self.data_transport = data_transport
        self.live_raw_endpoint = live_raw_endpoint
        self.live_checkpoint_endpoint = live_checkpoint_endpoint
        self.live_l2_endpoint = live_l2_endpoint
        self.live_bar_endpoint = live_bar_endpoint
        self.live_metrics_endpoint = live_metrics_endpoint
        self.live_high_watermark = live_high_watermark
        self.shard_count = shard_count
        self.shard_index = shard_index
        self.replica_count = replica_count
        self.replica_index = replica_index
        self.l2_max_symbols = l2_max_symbols
        self.l2_max_generations_per_symbol = l2_max_generations_per_symbol
        self.l2_max_book_levels_per_side = l2_max_book_levels_per_side
        self.recovery_tail_records = recovery_tail_records
        self.bar_max_active_bars = bar_max_active_bars
        self.bar_max_symbols = bar_max_symbols
        self.bar_max_generations_per_symbol = bar_max_generations_per_symbol
        self.checkpoint_offset_root = checkpoint_offset_root

    @classmethod
    def from_environment(cls) -> _Config:
        return cls(
            ipc_root=_path_env("DATA_PLATFORM_REALTIME_IPC_ROOT"),
            wal_root=_path_env("DATA_PLATFORM_REALTIME_RAW_WAL_ROOT"),
            archive_root=_path_env("DATA_PLATFORM_REALTIME_ARCHIVE_ROOT"),
            l2_root=_path_env("DATA_PLATFORM_REALTIME_L2_ROOT"),
            bar_root=_path_env("DATA_PLATFORM_REALTIME_BAR_ROOT"),
            calendar_path=_path_env("DATA_PLATFORM_REALTIME_CALENDAR"),
            calendar_sha256=_required_env("DATA_PLATFORM_REALTIME_CALENDAR_SHA256"),
            batch_size=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_WORKER_BATCH", default=256, maximum=4_096
            ),
            async_persistence_capacity=_power_of_two_env(
                "DATA_PLATFORM_REALTIME_ASYNC_PERSISTENCE_CAPACITY",
                default=65_536,
                maximum=1_048_576,
            ),
            data_transport=os.environ.get(
                "DATA_PLATFORM_REALTIME_DATA_TRANSPORT", "sqlite"
            ),
            live_raw_endpoint=os.environ.get(
                "DATA_PLATFORM_REALTIME_LIVE_RAW_ENDPOINT",
                "ipc:///run/data-platform-realtime/raw.ipc",
            ),
            live_checkpoint_endpoint=os.environ.get(
                "DATA_PLATFORM_REALTIME_LIVE_CHECKPOINT_ENDPOINT",
                "ipc:///run/data-platform-realtime/checkpoint.ipc",
            ),
            live_l2_endpoint=os.environ.get(
                "DATA_PLATFORM_REALTIME_LIVE_L2_ENDPOINT",
                "ipc:///run/data-platform-realtime/l2.ipc",
            ),
            live_bar_endpoint=os.environ.get(
                "DATA_PLATFORM_REALTIME_LIVE_BAR_ENDPOINT",
                "ipc:///run/data-platform-realtime/bars.ipc",
            ),
            live_metrics_endpoint=os.environ.get(
                "DATA_PLATFORM_REALTIME_LIVE_METRICS_ENDPOINT",
                "ipc:///run/data-platform-realtime/metrics.ipc",
            ),
            live_high_watermark=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_LIVE_HIGH_WATERMARK",
                default=65_536,
                maximum=1_048_576,
            ),
            shard_count=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_SHARD_COUNT", default=1, maximum=256
            ),
            shard_index=_non_negative_int_env(
                "DATA_PLATFORM_REALTIME_SHARD_INDEX", default=0, maximum=255
            ),
            replica_count=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_REPLICA_COUNT", default=1, maximum=4
            ),
            replica_index=_non_negative_int_env(
                "DATA_PLATFORM_REALTIME_REPLICA_INDEX", default=0, maximum=3
            ),
            l2_max_symbols=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_L2_MAX_SYMBOLS",
                default=100_000,
                maximum=1_000_000,
            ),
            l2_max_generations_per_symbol=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_L2_MAX_GENERATIONS_PER_SYMBOL",
                default=2,
                maximum=8,
            ),
            l2_max_book_levels_per_side=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_L2_MAX_BOOK_LEVELS_PER_SIDE",
                default=4_096,
                maximum=100_000,
            ),
            recovery_tail_records=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_RECOVERY_TAIL_RECORDS",
                default=4_096,
                maximum=1_000_000,
            ),
            bar_max_active_bars=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_BAR_MAX_ACTIVE_BARS",
                default=500_000,
                maximum=2_000_000,
            ),
            bar_max_symbols=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_BAR_MAX_SYMBOLS",
                default=100_000,
                maximum=1_000_000,
            ),
            bar_max_generations_per_symbol=_bounded_int_env(
                "DATA_PLATFORM_REALTIME_BAR_MAX_GENERATIONS_PER_SYMBOL",
                default=2,
                maximum=8,
            ),
            checkpoint_offset_root=Path(
                os.environ.get(
                    "DATA_PLATFORM_REALTIME_CHECKPOINT_OFFSET_ROOT",
                    str(_path_env("DATA_PLATFORM_REALTIME_RAW_WAL_ROOT").parent / "checkpoint-offset"),
                )
            ),
        )


def _run_role(role: RealtimeRole, config: _Config, stop_event: Event) -> None:
    _validate_role_config(role, config)
    if config.data_transport != "live":
        raise RoleServiceError("durable IPC deployment has been retired")
    _run_live_role(role, config, stop_event)


def _run_live_role(role: RealtimeRole, config: _Config, stop_event: Event) -> None:
    shard_topics = (
        f"raw.qmt.s{config.shard_index}.",
        "raw.qmt.all.",
    )
    if role is RealtimeRole.QMT_SOURCE:
        with ZmqLivePublisher(
            config.live_raw_endpoint,
            high_watermark=config.live_high_watermark,
            producer_replica_id="qmt-source",
        ) as publisher:
            binding_snapshot: list[Callable[[], object]] = [lambda: {}]

            def observe_binding(binding: object) -> None:
                snapshot_method = getattr(binding, "snapshot", None)
                if callable(snapshot_method):
                    binding_snapshot[0] = snapshot_method

            def source_snapshot() -> dict[str, int | float]:
                return {
                    **_numeric_snapshot(publisher.snapshot()),
                    **_numeric_snapshot(binding_snapshot[0]()),
                }

            output = QmtSourceLivePublisher(
                publisher, shard_count=config.shard_count
            )
            _run_with_live_telemetry(
                config,
                role="qmt-source",
                replica="owner",
                snapshot=source_snapshot,
                stop_event=stop_event,
                run=lambda: _run_qmt_binding_with_output(
                    output,
                    stop_event,
                    config,
                    binding_observer=observe_binding,
                ),
            )
        return
    if role is RealtimeRole.LEGACY_GATEWAY:
        _run_live_gateway(config, stop_event, legacy=True, fitted=False)
        return
    if role is RealtimeRole.METRICS_WORKER:
        _run_live_metrics(config, stop_event)
        return
    raise RoleServiceError("unsupported live realtime role")


def _run_pump(worker: _Pump, stop_event: Event, batch_size: int) -> None:
    _notify("READY=1")
    next_watchdog = 0.0
    while not stop_event.is_set():
        result = worker.pump(max_messages=batch_size)
        consumed = int(getattr(result, "consumed", 0))
        next_watchdog = _watchdog(next_watchdog)
        if consumed == 0:
            stop_event.wait(0.01)
    _notify("STOPPING=1")


def _run_live_pump(worker: _LivePump, stop_event: Event, batch_size: int) -> None:
    _notify("READY=1")
    next_watchdog = 0.0
    while not stop_event.is_set():
        worker.pump(max_messages=batch_size, timeout_ms=100)
        next_watchdog = _watchdog(next_watchdog)
    _notify("STOPPING=1")


def _run_bar(worker: _WatermarkPump, stop_event: Event, batch_size: int) -> None:
    _notify("READY=1")
    next_watermark = next_watchdog = 0.0
    watermark_ns = 0
    while not stop_event.is_set():
        result = worker.pump(max_messages=batch_size)
        now = time.monotonic()
        if now >= next_watermark:
            watermark_ns = _nondecreasing_wall_time_ns(watermark_ns)
            worker.advance_watermark(source_id="qmt", watermark_ns=watermark_ns)
            next_watermark = now + 1.0
        next_watchdog = _watchdog(next_watchdog)
        if result.consumed == 0:
            stop_event.wait(0.01)
    _notify("STOPPING=1")


def _run_live_bar(
    worker: _LiveWatermarkPump, stop_event: Event, batch_size: int
) -> None:
    _notify("READY=1")
    next_watermark = next_watchdog = 0.0
    watermark_ns = 0
    while not stop_event.is_set():
        result = worker.pump(max_messages=batch_size, timeout_ms=100)
        now = time.monotonic()
        if now >= next_watermark:
            watermark_ns = _nondecreasing_wall_time_ns(watermark_ns)
            worker.advance_watermark(source_id="qmt", watermark_ns=watermark_ns)
            next_watermark = now + 1.0
        next_watchdog = _watchdog(next_watchdog)
    _notify("STOPPING=1")






def _run_live_gateway(
    config: _Config, stop_event: Event, *, legacy: bool = False,
    fitted: bool = False,
) -> None:
    service = _recovered_gateway_service(config, legacy=legacy)
    endpoints, topics = _live_gateway_inputs(config, legacy=legacy)
    route = os.environ.get("DATA_PLATFORM_ORIGINAL_WS_ROUTE") if legacy else None
    isolated_route = _isolated_ws_route() if not legacy and not fitted else None
    replica_label = _original_gateway_replica(config.replica_index, route)
    if isolated_route:
        replica_label = _colored_replica(
            f"r{config.replica_index}-" + isolated_route.rsplit("/", 1)[1]
        )
    with (gateway_timing() if isolated_route == "/ws/l2-book" else nullcontext(None)) as hotpath_probe, ZmqLiveSubscriber(
        endpoints,
        topics=topics,
        high_watermark=config.live_high_watermark,
        observe_receive_time=hotpath_probe is not None,
    ) as subscriber:
        worker = GatewayLiveWorker(subscriber=subscriber, hub=service.hub,book_hotpath_probe=hotpath_probe)
        _run_with_live_telemetry(
            config,
            role="fitted-gateway" if fitted else ("legacy-gateway" if legacy else "ws-gateway"),
            replica=replica_label,
            snapshot=lambda: {**worker.snapshot(),**numeric_metrics(hotpath_probe)},
            cold_diagnostics=(lambda: persist_snapshot(hotpath_probe)) if hotpath_probe is not None else None,
            stop_event=stop_event,
            run=lambda: _serve_gateway(
                service,
                pump_once=lambda: worker.pump(
                    max_messages=config.batch_size, timeout_ms=100
                ).consumed,
                stop_event=stop_event,
                config=config,
                metrics_provider=lambda: _render_live_worker_metrics(
                    "legacy-gateway" if legacy else "ws-gateway",
                    replica_label,
                    _gateway_live_snapshot(
                        worker.snapshot(),
                        service.hub.snapshot() if isolated_route else None,
                    ),
                ),
                legacy=legacy,
                fitted=fitted,
                book_send_observer=hotpath_probe.before_send if hotpath_probe is not None else None,
            ),
        )


def _original_gateway_replica(index: int, route: str | None) -> str:
    names = {"/ws/quote": "quote", "/ws/poller/l2/quote": "l2quote",
             "/ws/poller/l2/order": "order", "/ws/poller/l2/transaction": "transaction"}
    return _colored_replica(f"r{index}" + ("-original-" + names[route] if route else ""))


def _live_gateway_inputs(
    config: _Config, *, legacy: bool
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Original Poller WS consume source callbacks only, never derived workers."""
    if legacy:
        from realtime.legacy_compat.native_hub import original_route_feeds
        feeds = original_route_feeds(os.environ.get("DATA_PLATFORM_ORIGINAL_WS_ROUTE"))
        topics = tuple(f"raw.qmt.{shard}.{feed}" for shard in
                       (*tuple(f"s{index}" for index in range(config.shard_count)), "all")
                       for feed in feeds)
        return (config.live_raw_endpoint,), topics
    route = _isolated_ws_route()
    if route == "/ws/raw":
        return (config.live_raw_endpoint,), ("raw.qmt.",)
    if route in {"/ws/l2-book", "/ws/bars"}:
        template = config.live_l2_endpoint if route == "/ws/l2-book" else config.live_bar_endpoint
        return tuple(_shard_endpoint(template, shard, replica)
                     for shard in range(config.shard_count)
                     for replica in range(config.replica_count)), (
                         "public.l2" if route == "/ws/l2-book" else "public.bars",)
    endpoints = (
        config.live_raw_endpoint,
        *tuple(
            _shard_endpoint(config.live_l2_endpoint, index, replica)
            for index in range(config.shard_count)
            for replica in range(config.replica_count)
        ),
    )
    topics = ("raw.qmt.", "public.l2")
    if not legacy:
        endpoints += tuple(
            _shard_endpoint(config.live_bar_endpoint, index, replica)
            for index in range(config.shard_count)
            for replica in range(config.replica_count)
        )
        topics += ("public.bars",)
    return endpoints, topics


def _run_live_metrics(config: _Config, stop_event: Event) -> None:
    registry = LiveMetricsRegistry(
        max_series=_bounded_int_env(
            "DATA_PLATFORM_REALTIME_METRICS_MAX_SERIES", default=64, maximum=1_024
        ),
        stale_after_seconds=_positive_float_env(
            "DATA_PLATFORM_REALTIME_METRICS_STALE_SECONDS", default=15.0
        ),
    )
    server = LiveMetricsHttpServer(
        registry,
        host=os.environ.get("DATA_PLATFORM_REALTIME_METRICS_HOST", "127.0.0.1"),
        port=_bounded_int_env(
            "DATA_PLATFORM_REALTIME_METRICS_PORT", default=9108, maximum=65_535
        ),
        external_metrics_path=Path(
            os.environ.get(
                "DATA_PLATFORM_REALTIME_MONITOR_PROMETHEUS_PATH",
                "/var/lib/data-platform/realtime/monitor/current.prom",
            )
        ),
    )
    server_thread = Thread(
        target=server.serve_forever,
        name="realtime-live-metrics-http",
        daemon=True,
    )
    with ZmqLiveSubscriber(
        (config.live_metrics_endpoint,),
        topics=("metrics.",),
        high_watermark=config.live_high_watermark,
        bind=True,
    ) as subscriber:
        server_thread.start()
        _notify("READY=1")
        try:
            while not stop_event.is_set():
                for message in subscriber.poll(
                    max_messages=config.batch_size, timeout_ms=200
                ):
                    registry.observe(message)
                _watchdog(0.0)
        finally:
            server.close()
            server_thread.join(timeout=5)
    _notify("STOPPING=1")


def _run_with_live_telemetry(
    config: _Config,
    *,
    role: str,
    replica: str,
    snapshot: Callable[[], object],
    stop_event: Event,
    run: Callable[[], None],
    cold_diagnostics: Callable[[], None] | None = None,
) -> None:
    attribution=configure_worker_attribution(role,replica)
    telemetry_stop = Event()

    def watchdog() -> None:
        next_watchdog = 0.0
        while not telemetry_stop.is_set() and not stop_event.is_set():
            next_watchdog = _watchdog(next_watchdog)
            telemetry_stop.wait(0.2)

    def report() -> None:
        try:
            with ZmqLivePublisher(
                config.live_metrics_endpoint,
                high_watermark=1_024,
                bind=False,
                producer_replica_id=f"metrics-{role}-{replica}",
                max_json_payload_bytes=65_536,
            ) as publisher:
                reporter = LiveMetricsReporter(
                    publisher=publisher,
                    role=role,
                    replica=replica,
                )
                def collect() -> dict[str, int | float]:
                    return {**_numeric_snapshot(snapshot()), **_process_metrics(),
                            **(attribution.metrics() if attribution is not None else {})}

                next_diagnostics = 0.0
                while not telemetry_stop.is_set() and not stop_event.is_set():
                    # Only the derived L2 role opts into lazy collection.
                    # Preserve original/source role execution paths unchanged.
                    reporter.maybe_publish(collect if role == "l2-worker" else collect())
                    now = time.monotonic()
                    if cold_diagnostics is not None and now >= next_diagnostics:
                        cold_diagnostics()
                        next_diagnostics = now + 1.0
                    telemetry_stop.wait(0.2)
        except Exception:
            # Telemetry is fail-open for the data path; node/systemd alerts still
            # report the missing heartbeat through the independent collector.
            return

    telemetry_thread = Thread(
        target=report,
        name=f"realtime-telemetry-{role}-{replica}",
        daemon=True,
    )
    watchdog_thread = Thread(
        target=watchdog,
        name=f"realtime-watchdog-{role}-{replica}",
        daemon=True,
    )
    telemetry_thread.start()
    watchdog_thread.start()
    try:
        run()
    finally:
        telemetry_stop.set()
        telemetry_thread.join(timeout=2)
        watchdog_thread.join(timeout=2)
        if cold_diagnostics is not None and not telemetry_thread.is_alive():
            cold_diagnostics()  # flush the last slow record after the pump stops
        if attribution is not None:
            attribution.close()


def _numeric_snapshot(value: object) -> dict[str, int | float]:
    if is_dataclass(value) and not isinstance(value, type):
        value = asdict(value)
    if not isinstance(value, dict):
        raise RoleServiceError("live telemetry snapshot must be a mapping")
    return {
        str(name): metric
        for name, metric in value.items()
        if isinstance(name, str)
        and isinstance(metric, (int, float))
        and not isinstance(metric, bool)
    }


def _filesystem_metrics(path: Path, *, prefix: str) -> dict[str, int]:
    details = os.statvfs(path)
    return {
        f"{prefix}_disk_free_bytes": details.f_bavail * details.f_frsize,
        f"{prefix}_disk_free_inodes": details.f_favail,
    }


def _render_live_worker_metrics(
    role: str, replica: str, snapshot: object
) -> str:
    labels = f'role="{role}",replica="{replica}"'
    return "".join(
        f"data_platform_realtime_{name}{{{labels}}} {value}\n"
        for name, value in sorted(_numeric_snapshot(snapshot).items())
    )


def _gateway_live_snapshot(
    worker_snapshot: object, hub_snapshot: object | None
) -> dict[str, int | float]:
    """Merge queue telemetry only for isolated derived WS gateways."""
    metrics = _numeric_snapshot(worker_snapshot)
    if hub_snapshot is not None:
        metrics.update(_numeric_snapshot(hub_snapshot))
    return metrics


def _process_metrics() -> dict[str, int | float]:
    rss_bytes = 0
    try:
        statm = Path("/proc/self/statm").read_text(encoding="ascii").split()
        rss_bytes = int(statm[1]) * int(os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    try:
        open_fds = len(tuple(Path("/proc/self/fd").iterdir()))
    except OSError:
        open_fds = 0
    return {
        "process_rss_bytes": rss_bytes,
        "process_cpu_seconds": time.process_time(),
        "process_open_fds": open_fds,
        "process_threads": active_count(),
    }


def _requires_public_gateway_security(mode: RuntimeMode, *, fitted: bool) -> bool:
    """Keep the internal fitted Unix socket outside the public JWT boundary."""

    return mode is RuntimeMode.PRODUCTION and not fitted


def _serve_gateway(
    service: RealtimeService,
    *,
    pump_once: Callable[[], int],
    stop_event: Event,
    config: _Config,
    metrics_provider: Callable[[], str],
    legacy: bool = False,
    fitted: bool = False,
    book_send_observer=None,
) -> None:
    error: list[BaseException] = []
    async_audit: AsyncGatewayAuditSink | None = None

    def pump() -> None:
        next_watchdog = 0.0
        try:
            while not stop_event.is_set():
                if pump_once() == 0:
                    stop_event.wait(0.001)
                next_watchdog = _watchdog(next_watchdog)
        except BaseException as caught:
            error.append(caught)
            stop_event.set()

    pump_thread = Thread(target=pump, name="realtime-ipc-gateway", daemon=True)
    pump_thread.start()
    try:
        import uvicorn

        mode = RuntimeMode(os.environ.get("DATA_PLATFORM_REALTIME_MODE", "disabled"))
        policy = None
        audit_sink = None
        if _requires_public_gateway_security(mode, fitted=fitted):
            access_mode = _required_env("DATA_PLATFORM_REALTIME_ACCESS_MODE")
            if access_mode != TRUSTED_INTRANET_ACCESS_MODE:
                raise RoleServiceError(
                    "production realtime access mode must be trusted-intranet"
                )
            resume_secret = _credential("resume-hmac-secret")
            policy = PublicWsSecurityPolicy(
                tls_terminated=True,
                identity_provider=TrustedIntranetIdentityProvider(),
                allow_raw=True,
                max_connections=_non_negative_int_env(
                    "DATA_PLATFORM_REALTIME_WS_MAX_CONNECTIONS",
                    default=0,
                    maximum=1_000_000,
                ),
                max_symbols=_bounded_int_env(
                    "DATA_PLATFORM_REALTIME_WS_MAX_SYMBOLS", default=100, maximum=10_000
                ),
                max_message_bytes=_bounded_int_env(
                    "DATA_PLATFORM_REALTIME_WS_MAX_MESSAGE_BYTES",
                    default=2_097_152,
                    maximum=16_777_216,
                ),
                max_bytes_per_second=_bounded_int_env(
                    "DATA_PLATFORM_REALTIME_WS_MAX_BYTES_PER_SECOND",
                    default=10_485_760,
                    maximum=1_073_741_824,
                ),
                resume_secret=resume_secret,
                send_timeout_seconds=_positive_float_env(
                    "DATA_PLATFORM_REALTIME_WS_SEND_TIMEOUT_SECONDS", default=2.0
                ),
                subscribe_timeout_seconds=_positive_float_env(
                    "DATA_PLATFORM_REALTIME_WS_SUBSCRIBE_TIMEOUT_SECONDS", default=5.0
                ),
            )
            async_audit = AsyncGatewayAuditSink(
                JsonlGatewayAuditSink(
                    _path_env("DATA_PLATFORM_REALTIME_GATEWAY_AUDIT_ROOT")
                ),
                capacity=config.async_persistence_capacity,
            )
            audit_sink = async_audit
        token_renewal_service = None
        app_options = {
            "owner_guard_passed": mode is RuntimeMode.PRODUCTION,
            "security_policy": policy,
            "audit_sink": audit_sink,
            "metrics_provider": metrics_provider,
            "health_metadata": {
                "deployment_color": os.environ.get(
                    "DATA_PLATFORM_REALTIME_DEPLOY_COLOR", "unassigned"
                ),
                "release_commit": os.environ.get(
                    "DATA_PLATFORM_REALTIME_RELEASE_COMMIT", "unknown"
                ),
                "replica": f"r{config.replica_index}",
            },
            "token_renewal_service": token_renewal_service,
        }
        if fitted:
            allowed_symbols = tuple(
                item.strip()
                for item in _required_env("DATA_PLATFORM_FITTED_ALLOWED_SYMBOLS").split(",")
                if item.strip()
            )
            app = create_fitted_socket_app(
                service,
                config=FittedSocketConfig(
                    auth_token=_text_credential("fitted-ws-token"),
                    allowed_symbols=allowed_symbols,
                    maximum_symbols=_bounded_int_env(
                        "DATA_PLATFORM_FITTED_MAX_SYMBOLS", default=100, maximum=10_000
                    ),
                    maximum_full_symbols=_bounded_int_env(
                        "DATA_PLATFORM_FITTED_MAX_FULL_SYMBOLS", default=20, maximum=1_000
                    ),
                ),
            )
        elif legacy:
            app = create_legacy_candidate_app(
                service,
                native_only=True,
                config=LegacyCompatibilityConfig(
                    backend_http_url=os.environ.get(
                        "DATA_PLATFORM_LEGACY_HTTP_BACKEND", "http://127.0.0.1:26011"
                    ),
                    backend_ws_url=os.environ.get(
                        "DATA_PLATFORM_LEGACY_WS_BACKEND", "ws://127.0.0.1:26011"
                    ),
                ),
                runtime_mode=mode,
                **app_options,
            )
        else:
            app = create_app(service, runtime_mode=mode, stream_route=_isolated_ws_route(),
                             book_send_observer=book_send_observer,**app_options)
        if fitted:
            socket_path = Path(_required_env("DATA_PLATFORM_FITTED_SOCKET"))
            if not socket_path.is_absolute() or socket_path.exists():
                raise RoleServiceError(
                    "fitted socket path must be absolute and unowned before bind"
                )
            uvicorn_config = uvicorn.Config(app, uds=str(socket_path), access_log=False)
        else:
            gateway_options: dict[str, object] = {
                "app": app,
                "host": os.environ.get(
                    "DATA_PLATFORM_LEGACY_HOST"
                    if legacy
                    else "DATA_PLATFORM_REALTIME_WS_HOST",
                    "127.0.0.1",
                ),
                "port": _bounded_int_env(
                    "DATA_PLATFORM_LEGACY_PORT"
                    if legacy
                    else "DATA_PLATFORM_REALTIME_WS_PORT",
                    default=28767 if legacy else 28765,
                    maximum=65_535,
                ),
                "access_log": False,
            }
            if not legacy:
                gateway_options["ws_max_size"] = _bounded_int_env(
                    "DATA_PLATFORM_REALTIME_WS_MAX_INBOUND_MESSAGE_BYTES",
                    default=65_536,
                    maximum=1_048_576,
                )
            uvicorn_config = uvicorn.Config(**gateway_options)
        server = uvicorn.Server(uvicorn_config)
        watcher = Thread(
            target=lambda: (_wait(stop_event), setattr(server, "should_exit", True)),
            daemon=True,
        )
        watcher.start()
        _notify("READY=1")
        server.run()
    finally:
        stop_event.set()
        pump_thread.join(timeout=5)
        if async_audit is not None:
            async_audit.close()
    if error:
        raise RoleServiceError("gateway IPC pump failed") from error[0]


def _run_qmt_binding(config: _Config, stop_event: Event) -> None:
    with DurableIpcBus(
        root=config.ipc_root,
        role=RealtimeRole.QMT_SOURCE.value,
        topics=QMT_IPC_TOPICS,
    ) as bus:
        _run_qmt_binding_with_output(QmtSourceIpcPublisher(bus), stop_event, config)


def _run_qmt_binding_with_output(
    output: object,
    stop_event: Event,
    config: _Config,
    *,
    binding_observer: Callable[[object], None] | None = None,
) -> None:
    try:
        dsn = _text_credential("control-plane-dsn")
        store = PostgresControlPlaneStore(psycopg_connection_factory(dsn))
    except (ControlPlaneError, RuntimeError) as error:
        raise RoleServiceError("QMT control-plane connection cannot be prepared") from error
    controller = SourceOwnerLeaseController(
        store=store,
        source_id="qmt",
        source_profile_ref=_required_env("DATA_PLATFORM_QMT_PROFILE_ID"),
        owner_instance_id=(
            os.environ.get("DATA_PLATFORM_QMT_OWNER_INSTANCE_ID")
            or f"{socket.gethostname()}:{os.getpid()}"
        ),
        lease_duration_ns=(
            _bounded_int_env(
                "DATA_PLATFORM_QMT_OWNER_LEASE_SECONDS", default=15, maximum=300
            )
            * 1_000_000_000
        ),
    )
    _run_controlled_qmt_binding(
        output,
        stop_event,
        controller=controller,
        module_loader=importlib.import_module,
        binding_observer=binding_observer,
    )


def _run_controlled_qmt_binding(
    output: object,
    stop_event: Event,
    *,
    controller: SourceOwnerLeaseController,
    module_loader: Callable[[str], object],
    binding_observer: Callable[[object], None] | None = None,
) -> None:
    """Acquire/fence ownership before importing or creating the real SDK binding."""
    control_endpoint = os.environ.get('DATA_PLATFORM_QMT_CONTROL_ENDPOINT', '').strip()
    if control_endpoint and (not control_endpoint.startswith('ipc:///')
                             or '\x00' in control_endpoint or '\n' in control_endpoint
                             or '\r' in control_endpoint):
        raise RoleServiceError('QMT source control endpoint must be a local IPC path')
    module_name = _required_env("DATA_PLATFORM_QMT_BINDING_MODULE")
    if not module_name.startswith("realtime.providers.qmt."):
        raise RoleServiceError("QMT binding must be inside the approved provider package")
    now = time.time_ns()
    if not controller.acquire(now_utc_ns=now):
        raise RoleServiceError("QMT owner lease is held by another instance")
    session = controller.start_session(
        subscription_manifest_hash=_required_env(
            "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256"
        ),
        source_sdk_release=_required_env("DATA_PLATFORM_QMT_SDK_RELEASE"),
        source_field_schema_revision=_required_env(
            "DATA_PLATFORM_QMT_FIELD_REVISION"
        ),
        activation_reason=SourceActivationReason.SDK_CONNECT,
        now_utc_ns=time.time_ns(),
    )
    if session is None:
        controller.release(now_utc_ns=time.time_ns())
        raise RoleServiceError("QMT source session generation could not be allocated")
    activation = QmtOwnerActivation(
        source_profile_ref=session.source_profile_ref,
        source_session_id=session.source_session_id,
        source_generation=session.source_generation,
        source_sdk_release=session.source_sdk_release,
        source_field_schema_revision=session.source_field_schema_revision,
        activation_reason=session.activation_reason,
    )
    renewal_stop = Event()
    renewal_interval = max(0.1, controller.lease_duration_ns / 3_000_000_000)
    renewal_failure: list[BaseException] = []

    def renew() -> None:
        while not renewal_stop.wait(renewal_interval):
            try:
                renewed = controller.renew(now_utc_ns=time.time_ns())
            except BaseException as error:
                controller.fence_publication()
                renewal_failure.append(error)
                _notify("STATUS=QMT owner lease renewal failed; stopping SDK binding")
                stop_event.set()
                return
            if not renewed:
                controller.fence_publication()
                renewal_failure.append(
                    RoleServiceError("QMT owner lease was fenced by another runtime")
                )
                _notify("STATUS=QMT owner lease lost; stopping SDK binding")
                stop_event.set()
                return

    renewal_thread = Thread(target=renew, name="qmt-owner-lease-renewal", daemon=True)
    renewal_thread.start()
    failed = False
    control_stop, control_ready = Event(), Event()
    control_thread: Thread | None = None
    try:
        module = module_loader(module_name)
        factory = getattr(module, "create_binding", None)
        if not callable(factory):
            raise RoleServiceError("QMT binding module lacks create_binding")
        binding = factory(
            output,
            activation=activation,
            publication_gate=controller,
        )
        if not callable(getattr(binding, "run", None)):
            raise RoleServiceError("QMT binding does not implement run")
        if binding_observer is not None:
            binding_observer(binding)
        ready_setter = getattr(binding, "set_ready_callback", None)
        if callable(ready_setter):
            def binding_ready() -> None:
                control_ready.set()
                _notify("READY=1")
            ready_setter(binding_ready)
        else:
            if control_endpoint:
                raise RoleServiceError('QMT source control requires a binding ready callback')
            _notify("READY=1")
        if control_endpoint:
            def publish_control() -> None:
                try:
                    run_source_control(
                        publisher_factory=lambda: ZmqLivePublisher(
                            control_endpoint, high_watermark=64,
                            producer_replica_id='qmt-source-control',
                        ),
                        activation=activation, ready=control_ready, stop=control_stop,
                        guarded_send=lambda send: controller.guarded_control_send(
                            send, now_utc_ns=time.time_ns(),
                            source_session_id=activation.source_session_id,
                            source_generation=activation.source_generation,
                        ),
                        period_seconds=1.0,
                        subscription_manifest_sha256=os.environ.get('DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256'),
                    )
                except Exception as error:
                    _notify('STATUS=QMT source control channel failed')
                    print(f'QMT source control channel failed: {type(error).__name__}', file=sys.stderr)
            control_thread = Thread(target=publish_control, name='qmt-source-control', daemon=True)
            control_thread.start()
        binding.run(stop_event=stop_event)
        if renewal_failure:
            raise RoleServiceError("QMT owner lease renewal failed closed") from renewal_failure[0]
    except BaseException:
        failed = True
        raise
    finally:
        control_stop.set()
        if control_thread is not None:
            control_thread.join(timeout=5)
            if control_thread.is_alive():
                _notify('STATUS=QMT source control thread did not stop')
                print('QMT source control thread did not stop', file=sys.stderr)
        renewal_stop.set()
        renewal_thread.join(timeout=5)
        if controller.session is not None:
            controller.end_session(
                end_reason="binding_failure" if failed else "process_stopped",
                now_utc_ns=time.time_ns(),
            )
        if controller.lease is not None:
            controller.release(now_utc_ns=time.time_ns())
        _notify("STOPPING=1")












def _validate_role_config(role: RealtimeRole, config: _Config) -> None:
    if role not in {RealtimeRole.QMT_SOURCE, RealtimeRole.LEGACY_GATEWAY, RealtimeRole.METRICS_WORKER}:
        raise RoleServiceError("role retired with cold persistence: " + role.value)
    if config.batch_size <= 0:
        raise RoleServiceError("worker batch must be positive")
    if role is RealtimeRole.QMT_SOURCE and not os.environ.get(
        "DATA_PLATFORM_QMT_BINDING_MODULE"
    ):
        raise RoleServiceError("QMT production binding is not installed; Step 8 is gated")
    if role is RealtimeRole.QMT_SOURCE:
        for name in (
            "DATA_PLATFORM_QMT_PROFILE_ID",
            "DATA_PLATFORM_QMT_SDK_RELEASE",
            "DATA_PLATFORM_QMT_FIELD_REVISION",
        ):
            _required_env(name)
        _sha256_env("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256")
    if config.data_transport not in {"live", "sqlite"}:
        raise RoleServiceError("realtime data transport must be live or sqlite")
    if config.shard_index >= config.shard_count:
        raise RoleServiceError("realtime shard index must be below shard count")
    if config.replica_index >= config.replica_count:
        raise RoleServiceError("realtime replica index must be below replica count")


def _qmt_catalog() -> SourceCatalog:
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














def _isolated_ws_route() -> str | None:
    route = os.environ.get("DATA_PLATFORM_REALTIME_WS_ROUTE")
    if route is not None and route not in {"/ws/raw", "/ws/l2-book", "/ws/bars"}:
        raise RoleServiceError("unsupported isolated WS route")
    return route


def _recovered_gateway_service(config: _Config, *, legacy: bool = False) -> RealtimeService:
    if not legacy:
        raise RoleServiceError("legacy derived interfaces have been retired")
    from realtime.legacy_compat.native_hub import NativePollerHub, original_route_feeds
    return RealtimeService(catalog=_qmt_catalog(), checkpoint_writes_enabled=False,
        hub=NativePollerHub(enabled_feeds=original_route_feeds(os.environ.get("DATA_PLATFORM_ORIGINAL_WS_ROUTE"))))








def _recovery_max_records() -> int:
    return _bounded_int_env(
        "DATA_PLATFORM_REALTIME_RECOVERY_MAX_RECORDS",
        default=1_000_000,
        maximum=10_000_000,
    )


def _is_production_session_id(value: object) -> bool:
    """Accept only canonical control-plane UUID session identities in production."""
    if not isinstance(value, str):
        return False
    try:
        return str(UUID(value)) == value.lower()
    except ValueError:
        return False


def _is_production_checkpoint_state(state: Mapping[str, object]) -> bool:
    return _is_production_session_id(state.get("source_session_id"))


def _is_production_qmt_fact(fact: object) -> bool:
    return (
        getattr(fact, "source_id", None) == "qmt"
        and _is_production_session_id(getattr(fact, "source_session_id", None))
    )




def _watchdog(next_watchdog: float) -> float:
    now = time.monotonic()
    if now >= next_watchdog:
        _notify("WATCHDOG=1")
        return now + 5.0
    return next_watchdog


def _watchdog_heartbeat(stop_event: Event, interval_seconds: float = 5.0) -> None:
    """Keep systemd liveness independent from long bounded cold-path work."""
    while not stop_event.is_set():
        _notify("WATCHDOG=1")
        stop_event.wait(interval_seconds)


def _nondecreasing_wall_time_ns(previous: int) -> int:
    return max(previous, time.time_ns())


def _notify(message: str) -> None:
    address = os.environ.get("NOTIFY_SOCKET")
    if not address or os.name == "nt":
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as client:
        client.connect(address)
        client.sendall(message.encode("utf-8"))


def _wait(event: Event) -> None:
    event.wait()


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RoleServiceError(f"required environment variable is missing: {name}")
    return value


def _credential(name: str, *, min_bytes: int = 32) -> bytes:
    directory = os.environ.get("CREDENTIALS_DIRECTORY")
    if not directory:
        raise RoleServiceError("systemd credential directory is unavailable")
    path = (Path(directory) / name).resolve()
    if path.parent != Path(directory).resolve():
        raise RoleServiceError("credential path is invalid")
    try:
        value = path.read_bytes().strip()
    except OSError as error:
        raise RoleServiceError("required systemd credential cannot be read") from error
    if len(value) < min_bytes:
        raise RoleServiceError("systemd credential is too short")
    return value


def _text_credential(name: str) -> str:
    value = _credential(name, min_bytes=1)
    try:
        decoded = value.decode("utf-8")
    except UnicodeDecodeError as error:
        raise RoleServiceError("systemd credential must be UTF-8 text") from error
    if not decoded or "\x00" in decoded:
        raise RoleServiceError("systemd text credential is invalid")
    return decoded


def _gateway_metrics(bus: DurableIpcBus, config: _Config) -> str:
    try:
        import resource

        maximum_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_bytes = int(maximum_rss * 1024)
    except ImportError:
        rss_bytes = 0
    try:
        open_fds = len(tuple(Path("/proc/self/fd").iterdir()))
    except OSError:
        open_fds = 0
    snapshot = collect_data_plane_health(
        process=ProcessObservation(
            role=RealtimeRole.WS_GATEWAY.value,
            rss_bytes=rss_bytes,
            cpu_seconds=time.process_time(),
            open_fd_count=open_fds,
            failure_total=0,
        ),
        ipc_topics=bus.snapshots(),
        disk_roots={"ipc": config.ipc_root, "audit": _path_env("DATA_PLATFORM_REALTIME_GATEWAY_AUDIT_ROOT")},
    )
    return render_prometheus(snapshot)


def _path_env(name: str) -> Path:
    return Path(_required_env(name)).resolve()


def _sha256_env(name: str) -> str:
    value = _required_env(name).lower()
    if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
        raise RoleServiceError(f"{name} must be a SHA-256 hex digest")
    return value


def _bounded_int_env(name: str, *, default: int, maximum: int) -> int:
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError as error:
        raise RoleServiceError(f"{name} must be an integer") from error
    if value <= 0 or value > maximum:
        raise RoleServiceError(f"{name} is outside the approved bound")
    return value


def _non_negative_int_env(name: str, *, default: int, maximum: int) -> int:
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError as error:
        raise RoleServiceError(f"{name} must be an integer") from error
    if value < 0 or value > maximum:
        raise RoleServiceError(f"{name} is outside the approved bound")
    return value


def _positive_float_env(name: str, *, default: float) -> float:
    raw = os.environ.get(name, str(default))
    try:
        value = float(raw)
    except ValueError as error:
        raise RoleServiceError(f"{name} must be a number") from error
    if value <= 0:
        raise RoleServiceError(f"{name} must be positive")
    return value


def _shard_endpoint(template: str, shard_index: int, replica_index: int) -> str:
    try:
        endpoint = template.format(shard=shard_index, replica=replica_index)
    except (KeyError, ValueError) as error:
        raise RoleServiceError("live shard endpoint template is invalid") from error
    if "{shard}" not in template and shard_index != 0:
        raise RoleServiceError("multi-shard endpoint must contain {shard}")
    if "{replica}" not in template and replica_index != 0:
        raise RoleServiceError("multi-replica endpoint must contain {replica}")
    return endpoint


def _colored_replica(replica: str) -> str:
    color = os.environ.get("DATA_PLATFORM_REALTIME_DEPLOY_COLOR", "").strip()
    if not color:
        return replica
    if color not in {"blue", "green"}:
        raise RoleServiceError("realtime deployment color must be blue or green")
    return f"{color}-{replica}"


def _power_of_two_env(name: str, *, default: int, maximum: int) -> int:
    value = _bounded_int_env(name, default=default, maximum=maximum)
    if value & (value - 1):
        raise RoleServiceError(f"{name} must be a power of two")
    return value


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["RoleServiceError", "main"]
