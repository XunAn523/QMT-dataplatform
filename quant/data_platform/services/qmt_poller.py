"""QMT native callback receiver, IPC publisher and daily-Parquet ingress.

L1/L2: subscribe_quote + xtdata.run() native callbacks (trading session only)

启动: python -m quant.data_platform.services.qmt_poller --env dev
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import os
import queue
import signal
import socket
import sys
import threading
import time
import uuid
from collections import defaultdict
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from typing import Callable, List, TextIO
from zoneinfo import ZoneInfo

from quant.data_platform.services.qmt_health import (
    QmtCallbackMonitor,
    QmtHealthState,
    QmtHeartbeatPublisher,
    create_qmt_watchdog_reporter,
    safe_watchdog_close,
    safe_watchdog_transition,
)
from quant.shared.market_data.latest_frame import LatestFrameDatagramPublisher
from quant.shared.market_data.l2_event_transport import L2EventStreamPublisher

logger = logging.getLogger(__name__)

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

_QMT_SDK_INIT_HOST = "127.0.0.1"
_QMT_SDK_INIT_PORT = 58609
_QMT_POLLER_LOCK_PATH = "/tmp/xuanling-qmt-poller.lock"
QMT_RECOVERY_EXIT_CODE = 75


class QmtPollerStartupError(RuntimeError):
    """Raised before QMT SDK initialization when another poller may be active."""


class QmtPollerShutdownError(RuntimeError):
    """Raised when poller worker or native SDK resources cannot be released."""


class QmtShutdownTimeoutError(QmtPollerShutdownError):
    """Raised when the native adapter close call exceeds its hard deadline."""


class QmtCallbackDrainTimeoutError(QmtPollerShutdownError):
    """Raised when in-flight native callbacks cannot drain during shutdown."""


class QmtPortOrphanedError(QmtPollerShutdownError):
    """Raised when xtdatacenter keeps the fixed SDK port after shutdown."""


class QmtPollerCleanupError(QmtPollerShutdownError):
    """Aggregate bounded cleanup failures while retaining typed incidents."""

    def __init__(self, failures: list[BaseException]):
        self.failures = list(failures)
        super().__init__("; ".join(str(failure) for failure in self.failures))


class QmtPollerRecoveryRequired(RuntimeError):
    """Raised when an external supervisor must replace the SDK process."""


class QmtL2StalledError(QmtPollerRecoveryRequired):
    """Raised when source-time progress stops during an active market session."""

    def __init__(
        self,
        message: str,
        *,
        stale_for: float | None = None,
        symbol_count: int | None = None,
        observed_streams: int | None = None,
        progress_count: int | None = None,
    ):
        super().__init__(message)
        self.stale_for = stale_for
        self.symbol_count = symbol_count
        self.observed_streams = observed_streams
        self.progress_count = progress_count


class QmtL2SubscriptionError(QmtPollerRecoveryRequired):
    """Raised when one or more required L2 subscriptions are rejected."""

    def __init__(
        self,
        message: str,
        *,
        actual: int | None = None,
        expected: int | None = None,
        symbols: list[str] | None = None,
    ):
        super().__init__(message)
        self.actual = actual
        self.expected = expected
        self.symbols = list(symbols or [])


class QmtL2SubscriptionCircuitOpenError(QmtL2SubscriptionError):
    """Raised when the adapter's explicit subscription circuit is open."""

    def __init__(self, message: str, *, circuit_entries: list[dict] | None = None, **kwargs):
        super().__init__(message, **kwargs)
        self.circuit_entries = list(circuit_entries or [])


class QmtPollerThreadExitedError(QmtPollerRecoveryRequired):
    """Raised when a required QMT worker exits unexpectedly."""

    def __init__(self, thread_names: list[str]):
        self.thread_names = sorted(set(thread_names))
        super().__init__(f"QMT Poller 必需线程意外退出: {', '.join(self.thread_names)}")


_ACTIVE_WATCHDOG_REPORTER = None


def _set_active_watchdog_reporter(reporter) -> None:
    global _ACTIVE_WATCHDOG_REPORTER
    _ACTIVE_WATCHDOG_REPORTER = reporter


def _acquire_qmt_poller_lock(lock_path: str | Path | None = None) -> TextIO | None:
    """Hold a machine-wide non-blocking lock for the lifetime of the poller."""
    if os.name != "posix":
        return None

    import fcntl

    path = Path(lock_path or os.getenv("QMT_POLLER_LOCK_FILE", _QMT_POLLER_LOCK_PATH))
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        handle = path.open("a+", encoding="utf-8")
    except OSError as exc:
        raise QmtPollerStartupError(f"无法打开 QMT Poller 单实例锁 {path}: {exc}") from exc

    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        handle.seek(0)
        owner = handle.read().strip() or "owner metadata unavailable"
        handle.close()
        raise QmtPollerStartupError(
            "QMT Poller 已在运行，禁止同时启动 DEV/PROD 两个实例；"
            f"lock={path} owner={owner}。执行 pgrep -af qmt_poller 检查现有进程。"
        ) from exc

    metadata = {
        "pid": os.getpid(),
        "argv": sys.argv,
        "cwd": os.getcwd(),
        "started_at": datetime.now().astimezone().isoformat(),
    }
    handle.seek(0)
    handle.truncate()
    handle.write(json.dumps(metadata, ensure_ascii=False))
    handle.flush()
    return handle


def _ensure_qmt_sdk_init_port_available(
    host: str = _QMT_SDK_INIT_HOST,
    port: int = _QMT_SDK_INIT_PORT,
) -> None:
    """Fail before loading the native SDK when its fixed init port is occupied."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind((host, port))
    except OSError as exc:
        raise QmtPollerStartupError(
            f"QMT SDK 初始化端口 {host}:{port} 已占用。通常已有 qmt_poller/xtdatacenter；"
            "不要重复启动。执行 pgrep -af qmt_poller 和 "
            f"ss -ltnp 'sport = :{port}' 检查占用进程。"
        ) from exc
    finally:
        probe.close()


def _safe_cleanup(name: str, cleanup: Callable[[], None]) -> None:
    """Run one cleanup without preventing the remaining ExitStack callbacks."""
    try:
        cleanup()
    except Exception:
        logger.exception("QMT Poller cleanup failed: %s", name)


def _close_qmt_adapter(adapter, timeout_seconds: float | None = None) -> None:
    """Close native QMT resources with a watchdog around blocking C calls."""
    timeout = timeout_seconds
    if timeout is None:
        timeout = max(1, _env_int("QMT_ADAPTER_SHUTDOWN_TIMEOUT_SECONDS", 15))
    result: queue.Queue = queue.Queue(maxsize=1)

    def _close():
        try:
            result.put((True, adapter.close()))
        except BaseException as exc:
            result.put((False, exc))

    thread = threading.Thread(target=_close, daemon=True, name="qmt-adapter-shutdown")
    thread.start()
    thread.join(timeout=timeout)
    if thread.is_alive():
        raise QmtShutdownTimeoutError(
            f"QMT adapter shutdown 未在 {timeout:.1f}s 内完成；需要 supervisor 强制结束进程组"
        )

    ok, value = result.get_nowait()
    if not ok:
        raise QmtPollerShutdownError("QMT adapter shutdown 抛出异常") from value
    if value is False:
        raise QmtPollerShutdownError(
            "QMT adapter 原生资源未完全清理；检查日志、xtdatacenter 和 58609"
        )


def _install_shutdown_handlers(stop_event: threading.Event) -> Callable[[], None]:
    """Ask the main loop and workers to stop, then return a signal restorer."""
    previous = {}

    def _request_shutdown(signum, _frame):
        logger.info("QMT Poller 收到退出信号: %s", signum)
        stop_event.set()

    for signum in (signal.SIGTERM, signal.SIGINT):
        previous[signum] = signal.getsignal(signum)
        signal.signal(signum, _request_shutdown)

    def _restore() -> None:
        for signum, handler in previous.items():
            signal.signal(signum, handler)

    return _restore


def _stop_requested(stop_event: threading.Event | None) -> bool:
    return stop_event is not None and stop_event.is_set()


def _wait_or_stop(stop_event: threading.Event | None, timeout: float) -> bool:
    if stop_event is None:
        time.sleep(timeout)
        return False
    return stop_event.wait(timeout)


def _stop_and_join_poll_threads(
    stop_event: threading.Event,
    threads: list[threading.Thread],
    timeout_seconds: float | None = None,
) -> None:
    """Stop poll loops and wait before the adapter/native SDK is closed."""
    stop_event.set()
    timeout = timeout_seconds
    if timeout is None:
        timeout = max(1, _env_int("QMT_POLLER_THREAD_STOP_TIMEOUT_SECONDS", 15))
    deadline = time.monotonic() + timeout
    for thread in threads:
        if thread.ident is None or thread is threading.current_thread():
            continue
        thread.join(timeout=max(0.0, deadline - time.monotonic()))

    alive = [thread.name for thread in threads if thread.is_alive()]
    if alive:
        raise QmtPollerShutdownError(
            f"QMT Poller 后台线程未在 {timeout:.1f}s 内退出: {', '.join(alive)}"
        )
    logger.info("QMT Poller 后台线程已停止: %s", ", ".join(t.name for t in threads) or "none")


def _wait_for_qmt_sdk_port_release(
    timeout_seconds: float | None = None,
    interval: float = 0.1,
) -> None:
    """Verify native shutdown released 58609 before reporting a clean exit."""
    timeout = timeout_seconds
    if timeout is None:
        timeout = max(1, _env_int("QMT_SDK_SHUTDOWN_TIMEOUT_SECONDS", 10))
    deadline = time.monotonic() + timeout
    while True:
        try:
            _ensure_qmt_sdk_init_port_available()
            logger.info("QMT SDK 初始化端口已释放: %s:%d", _QMT_SDK_INIT_HOST, _QMT_SDK_INIT_PORT)
            return
        except QmtPollerStartupError:
            if time.monotonic() >= deadline:
                break
            time.sleep(interval)
    raise QmtPortOrphanedError(
        f"QMT SDK shutdown 后 {_QMT_SDK_INIT_HOST}:{_QMT_SDK_INIT_PORT} "
        f"仍未在 {timeout:.1f}s 内释放；检查 orphan xtdatacenter"
    )


class _CallbackGate:
    """Reject new native callbacks after stop and drain callbacks already running."""

    def __init__(
        self,
        stop_event: threading.Event,
        callback_monitor: QmtCallbackMonitor | None = None,
    ):
        self.stop_event = stop_event
        self.callback_monitor = callback_monitor
        self._condition = threading.Condition()
        self._active = 0

    def wrap(self, callback):
        def _guarded(datas):
            with self._condition:
                if self.stop_event.is_set():
                    return
                self._active += 1
            token = (
                self.callback_monitor.begin(getattr(callback, "__name__", "native_l2"))
                if self.callback_monitor is not None
                else None
            )
            try:
                callback(datas)
            except BaseException as exc:
                if self.callback_monitor is not None:
                    self.callback_monitor.record_error(
                        getattr(callback, "__name__", "native_l2"),
                        exc,
                    )
                raise
            finally:
                if self.callback_monitor is not None and token is not None:
                    self.callback_monitor.finish(token)
                with self._condition:
                    self._active -= 1
                    if self._active == 0:
                        self._condition.notify_all()

        return _guarded

    def stop_accepting(self) -> None:
        with self._condition:
            self.stop_event.set()

    def wait_for_idle(self, timeout_seconds: float | None = None) -> None:
        timeout = timeout_seconds
        if timeout is None:
            timeout = max(1, _env_int("QMT_CALLBACK_DRAIN_TIMEOUT_SECONDS", 10))
        deadline = time.monotonic() + timeout
        with self._condition:
            while self._active:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise QmtCallbackDrainTimeoutError(
                        f"QMT 原生回调未在 {timeout:.1f}s 内排空: active={self._active}"
                    )
                self._condition.wait(timeout=remaining)


def _freeze_callback_payload(datas):
    """Detach callback-owned buffers before returning to the QMT SDK."""
    if isinstance(datas, dict):
        return {key: _freeze_callback_payload(value) for key, value in datas.items()}
    if isinstance(datas, list):
        return [_freeze_callback_payload(value) for value in datas]
    if isinstance(datas, tuple):
        return tuple(_freeze_callback_payload(value) for value in datas)
    if hasattr(datas, "dtype") or hasattr(datas, "shape"):
        copier = getattr(datas, "copy", None)
        if callable(copier):
            return copier()
    return copy.deepcopy(datas)


class _CallbackWorkQueue:
    """Bounded realtime FIFO which never blocks a native QMT callback."""

    def __init__(self, name: str, capacity: int, fatal_callback=None):
        self.name = name
        self._queue: queue.Queue = queue.Queue(maxsize=max(1, int(capacity)))
        self._fatal_callback = fatal_callback
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self.enqueued_count = 0
        self.processed_count = 0
        self.failed_count = 0
        self.dropped_count = 0
        self.last_processed_monotonic = 0.0

    def start(self) -> None:
        self._thread.start()

    def offer(self, callback, datas, metadata: dict) -> bool:
        try:
            self._queue.put_nowait((callback, datas, metadata))
            self.enqueued_count += 1
            return True
        except queue.Full:
            # This is a P0 realtime branch.  Evict the oldest queued batch to
            # retain the newest source state, record a sequence-visible gap and
            # return immediately to the QMT SDK.  In particular, neither a
            # slow WS/API consumer nor a disconnected UDS peer may turn into
            # unbounded memory or a blocking native callback.
            try:
                self._queue.get_nowait()
                self._queue.task_done()
            except queue.Empty:
                return False
            try:
                self._queue.put_nowait((callback, datas, metadata))
            except queue.Full:
                return False
            self.enqueued_count += 1
            self.dropped_count += 1
            if self.dropped_count == 1 or self.dropped_count % 1000 == 0:
                logger.warning(
                    "%s saturated; evicted oldest realtime batch (dropped_total=%d)",
                    self.name,
                    self.dropped_count,
                )
            return False

    def _run(self) -> None:
        while not self._stop.is_set() or not self._queue.empty():
            try:
                callback, datas, metadata = self._queue.get(timeout=0.1)
            except queue.Empty:
                continue
            try:
                _CALLBACK_CONTEXT.value = metadata
                callback(datas)
                self.processed_count += 1
                self.last_processed_monotonic = time.monotonic()
            except BaseException as exc:
                self.failed_count += 1
                logger.exception("%s callback work failed", self.name)
                if self._fatal_callback is not None:
                    self._fatal_callback(exc)
            finally:
                _CALLBACK_CONTEXT.value = None
                self._queue.task_done()

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "queue_depth": self._queue.qsize(),
            "queue_maxsize": self._queue.maxsize,
            "enqueued_count": self.enqueued_count,
            "processed_count": self.processed_count,
            "failed_count": self.failed_count,
            "dropped_count": self.dropped_count,
            "last_processed_age_seconds": (
                max(0.0, time.monotonic() - self.last_processed_monotonic)
                if self.last_processed_monotonic
                else None
            ),
            "worker_alive": self._thread.is_alive(),
        }

    def stop(self, drain: bool = True) -> None:
        if drain:
            self._queue.join()
        else:
            while True:
                try:
                    self._queue.get_nowait()
                except queue.Empty:
                    break
                else:
                    self._queue.task_done()
        self._stop.set()
        self._thread.join(timeout=max(1, _env_int("QMT_CALLBACK_DRAIN_TIMEOUT_SECONDS", 10)))
        if self._thread.is_alive():
            raise QmtCallbackDrainTimeoutError(f"{self.name} did not stop")


_CALLBACK_CONTEXT = threading.local()


class _LatestCallbackWorkQueue:
    """One pending callback per period/symbol; newer complete frames replace old."""

    def __init__(self, name: str):
        self.name = name
        self._condition = threading.Condition()
        self._pending: dict[tuple[str, str], tuple[Callable, dict, dict]] = {}
        self._stop = False
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self.replaced_count = 0

    def start(self) -> None:
        self._thread.start()

    def offer(self, period: str, callback, datas, metadata: dict) -> None:
        if not isinstance(datas, dict):
            return
        with self._condition:
            if self._stop:
                return
            for symbol, records in datas.items():
                key = (str(period), str(symbol))
                if key in self._pending:
                    self.replaced_count += 1
                self._pending[key] = (
                    callback,
                    {symbol: records},
                    dict(metadata),
                )
            self._condition.notify()

    def _take(self) -> list[tuple[Callable, dict, dict]]:
        with self._condition:
            while not self._pending and not self._stop:
                self._condition.wait(timeout=0.5)
            if not self._pending:
                return []
            items = list(self._pending.values())
            self._pending.clear()
            return items

    def _run(self) -> None:
        while True:
            items = self._take()
            with self._condition:
                if self._stop and not items and not self._pending:
                    return
            for callback, datas, metadata in items:
                try:
                    _CALLBACK_CONTEXT.value = metadata
                    callback(datas)
                except Exception:
                    # Realtime conversion/IPC is a best-current-state branch;
                    # failures never stop Native callback reception or cold.
                    logger.warning("%s callback work failed", self.name, exc_info=True)
                finally:
                    _CALLBACK_CONTEXT.value = None

    def stop(self, drain: bool = True) -> None:
        with self._condition:
            if not drain:
                self._pending.clear()
            self._stop = True
            self._condition.notify_all()
        self._thread.join(
            timeout=max(1, _env_int("QMT_CALLBACK_DRAIN_TIMEOUT_SECONDS", 10))
        )
        if self._thread.is_alive():
            raise QmtCallbackDrainTimeoutError(f"{self.name} did not stop")


class RealtimeCallbackDispatcher:
    """Assign callback lineage and isolate bounded realtime publisher work."""

    def __init__(self, fatal_callback=None, queue_size: int | None = None):
        self.producer_epoch = uuid.uuid4().hex
        self._sequence = 0
        self._period_sequences: dict[str, int] = defaultdict(int)
        self._symbol_period_sequences: dict[tuple[str, str], int] = defaultdict(int)
        self._lock = threading.Lock()
        capacity = max(
            1,
            int(
                queue_size
                if queue_size is not None
                else _env_int("QMT_REALTIME_CALLBACK_QUEUE_SIZE", 8192)
            ),
        )
        self._workers = {
            period: _CallbackWorkQueue(
                f"qmt-realtime-{period}-dispatcher",
                capacity,
                fatal_callback,
            )
            for period in ("l2quote", "l2order", "l2transaction", "tick")
        }

    def start(self) -> None:
        for worker in self._workers.values():
            worker.start()

    def dispatch(
        self,
        callback,
        datas,
        *,
        period: str = "",
    ) -> tuple[object, dict]:
        callback_received_monotonic_ns = time.monotonic_ns()
        callback_received_ts_ns = time.time_ns()
        frozen = _freeze_callback_payload(datas)
        with self._lock:
            self._sequence += 1
            sequence = self._sequence
            normalized_period = str(period or "")
            self._period_sequences[normalized_period] += 1
            symbol_period_sequences: dict[str, int] = {}
            if isinstance(frozen, dict):
                for symbol in frozen:
                    key = (normalized_period, str(symbol))
                    self._symbol_period_sequences[key] += 1
                    symbol_period_sequences[str(symbol)] = self._symbol_period_sequences[key]
            metadata = {
                "producer_epoch": self.producer_epoch,
                "native_callback_seq": sequence,
                "period": normalized_period,
                "period_callback_seq": self._period_sequences[normalized_period],
                "symbol_period_sequences": symbol_period_sequences,
                "qmt_callback_received_monotonic_ns": callback_received_monotonic_ns,
                "qmt_callback_received_ts_ns": callback_received_ts_ns,
            }
            if callback is not None:
                worker = self._workers.get(normalized_period)
                if worker is None:
                    raise ValueError(
                        f"unsupported realtime callback period {normalized_period!r}"
                    )
                worker.offer(callback, frozen, metadata)
        return frozen, metadata

    def stop(self, drain: bool = True) -> None:
        for worker in self._workers.values():
            worker.stop(drain=drain)

    def snapshot(self) -> dict:
        return {
            "producer_epoch": self.producer_epoch,
            "native_callback_seq": self._sequence,
            "period_callback_sequences": dict(self._period_sequences),
            "workers": {
                period: worker.snapshot()
                for period, worker in self._workers.items()
            },
        }


class _PollerRuntime:
    """Own runtime resources and enforce one shutdown order."""

    def __init__(self, stop_event: threading.Event):
        self.stop_event = stop_event
        self.callback_monitor = QmtCallbackMonitor(
            error_window_seconds=max(
                1,
                _env_int("QMT_CALLBACK_ERROR_STORM_WINDOW_SECONDS", 60),
            )
        )
        self.callback_gate = _CallbackGate(stop_event, self.callback_monitor)
        self.sdk_initialization_attempted = False
        self.adapter = None
        self.realtime_dispatcher = None
        self.latest_frame_publisher: LatestFrameDatagramPublisher | None = None
        self.l2_event_publisher: L2EventStreamPublisher | None = None
        self.heartbeat_publisher: QmtHeartbeatPublisher | None = None
        self.poll_threads: list[threading.Thread] = []
        self.fatal_error: BaseException | None = None
        self.fatal_error_lock = threading.Lock()

    def set_fatal_error(self, exc: BaseException) -> None:
        """Retain the first fatal error and make the main loop leave promptly."""

        with self.fatal_error_lock:
            if self.fatal_error is None:
                self.fatal_error = exc
        self.stop_event.set()

    def raise_if_failed(self) -> None:
        with self.fatal_error_lock:
            error = self.fatal_error
        if error is not None:
            raise error

    def stop_requested_or_raise(self) -> bool:
        if not self.stop_event.is_set():
            return False
        self.raise_if_failed()
        return True

    def close(self) -> None:
        # A stuck poller may still be inside the adapter. Do not race it with native shutdown.
        self.callback_gate.stop_accepting()
        if self.heartbeat_publisher is not None:
            self.heartbeat_publisher.stop()
        cleanup_errors: list[BaseException] = []
        pollers_stopped = True
        try:
            _stop_and_join_poll_threads(self.stop_event, self.poll_threads)
        except QmtPollerShutdownError as exc:
            pollers_stopped = False
            cleanup_errors.append(exc)

        callbacks_drained = True
        try:
            self.callback_gate.wait_for_idle()
        except QmtCallbackDrainTimeoutError as exc:
            callbacks_drained = False
            cleanup_errors.append(exc)

        if self.adapter is not None and callbacks_drained and pollers_stopped:
            try:
                _close_qmt_adapter(self.adapter)
            except QmtPollerShutdownError as exc:
                cleanup_errors.append(exc)

        if self.realtime_dispatcher is not None and callbacks_drained:
            try:
                # Bounded queues already expose any discarded batch through
                # producer sequences.  Shutdown must never wait for a slow
                # downstream UDS/WS consumer to drain them.
                self.realtime_dispatcher.stop(drain=False)
            except Exception as exc:
                logger.exception("QMT Poller cleanup failed: realtime dispatcher")
                cleanup_errors.append(
                    QmtPollerShutdownError(f"realtime dispatcher: {exc}")
                )

        if self.latest_frame_publisher is not None:
            try:
                self.latest_frame_publisher.stop()
            except Exception as exc:
                logger.exception("QMT Poller cleanup failed: latest frame publisher")
                cleanup_errors.append(
                    QmtPollerShutdownError(f"latest frame publisher: {exc}")
                )

        if self.l2_event_publisher is not None:
            try:
                self.l2_event_publisher.stop()
            except Exception as exc:
                logger.exception("QMT Poller cleanup failed: L2 event publisher")
                cleanup_errors.append(
                    QmtPollerShutdownError(f"L2 event publisher: {exc}")
                )

        if (
            self.sdk_initialization_attempted
            and callbacks_drained
            and pollers_stopped
            and not _env_bool("QMT_POLLER_SUPERVISED", False)
        ):
            try:
                _wait_for_qmt_sdk_port_release()
            except QmtPollerShutdownError as exc:
                cleanup_errors.append(exc)

        if cleanup_errors:
            raise QmtPollerCleanupError(cleanup_errors)



















def _record_to_dict(record) -> dict:
    """QMT 回调 record → dict。兼容 ndarray(dtype.names) 和纯 dict。"""
    if isinstance(record, dict):
        return record
    if hasattr(record, "dtype") and record.dtype.names:
        return dict(zip(record.dtype.names, record.tolist() if hasattr(record, "tolist") else record))
    return {"raw": str(record)}


_L2_EVENT_TYPE_BY_KEY = {
    "orderbook": "orderbook",
    "l2_trade": "trade",
    "l2_order": "order",
}


class L2EventSequencer:
    """Thread-safe per-symbol sequence for realtime L2 events."""

    def __init__(self):
        self._values: dict[str, int] = defaultdict(int)
        self._lock = threading.Lock()

    def next(self, symbol: str) -> int:
        with self._lock:
            self._values[symbol] += 1
            return self._values[symbol]


def _now_ms() -> int:
    return int(time.time() * 1000)


def _first_value(row_or_rows):
    if isinstance(row_or_rows, list) and row_or_rows:
        return row_or_rows[-1]
    return row_or_rows


def _coerce_epoch_ms(value) -> int | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return int(value.timestamp() * 1000)
    # QMT native callbacks commonly encode exchange-local time as
    # YYYYMMDDHHMMSS or YYYYMMDDHHMMSSmmm.  Parse that calendar value before
    # applying generic Unix magnitude rules; otherwise a 17-digit QMT time is
    # mistaken for nanoseconds and can appear fresh for centuries.
    calendar_text = str(value).strip()
    if calendar_text.isdigit() and len(calendar_text) in {14, 17}:
        try:
            year = int(calendar_text[:4])
            if 1990 <= year <= 2200:
                parsed = datetime.strptime(
                    calendar_text[:14], "%Y%m%d%H%M%S"
                ).replace(tzinfo=_SHANGHAI_TZ)
                milliseconds = (
                    int(calendar_text[14:17]) if len(calendar_text) == 17 else 0
                )
                return int(parsed.timestamp() * 1000) + milliseconds
        except (TypeError, ValueError):
            return None
    if isinstance(value, (int, float)):
        n = float(value)
        if n <= 0:
            return None
        if n > 1e16:  # ns
            return int(n / 1_000_000)
        if n > 1e13:  # us
            return int(n / 1_000)
        if n > 1e11:  # ms
            return int(n)
        if n > 1e9:  # s
            return int(n * 1000)
        return None
    text = calendar_text
    if not text:
        return None
    try:
        return _coerce_epoch_ms(float(text))
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _extract_source_ts_ms(payload) -> int | None:
    row = _first_value(payload)
    if not isinstance(row, dict):
        return None
    for key in (
        "source_ts",
        "source_timestamp",
        "timestamp",
        "time",
        "datetime",
        "created_at",
        "event_time",
    ):
        ms = _coerce_epoch_ms(row.get(key))
        if ms:
            return ms
    return None




def _extract_source_marker(payload) -> str | None:
    """Return the native source-time identity without assuming its numeric encoding."""
    row = _first_value(payload)
    if not isinstance(row, dict):
        return None
    for key in (
        "source_ts",
        "source_timestamp",
        "timestamp",
        "time",
        "datetime",
        "created_at",
        "event_time",
    ):
        value = row.get(key)
        if value not in (None, ""):
            return f"{key}:{value}"
    return None


class L2ActivityTracker:
    """Track actual native source-time progress, not Redis writes or WS heartbeats."""

    def __init__(self, monotonic: Callable[[], float] = time.monotonic):
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._markers: dict[tuple[str, str], str] = {}
        self._last_progress = monotonic()
        self._progress_count = 0
        self._advance_count = 0
        self._last_progress_by_event: dict[str, float] = {}
        self._progress_count_by_event: dict[str, int] = defaultdict(int)
        self._advance_count_by_event: dict[str, int] = defaultdict(int)

    def observe(self, symbol: str, event_type: str, payload) -> bool:
        marker = _extract_source_marker(payload)
        if marker is None:
            return False
        key = (symbol, event_type)
        with self._lock:
            if self._markers.get(key) == marker:
                return False
            is_advance = key in self._markers
            self._markers[key] = marker
            observed_at = self._monotonic()
            self._last_progress = observed_at
            self._last_progress_by_event[event_type] = observed_at
            self._progress_count += 1
            self._progress_count_by_event[event_type] += 1
            if is_advance:
                self._advance_count += 1
                self._advance_count_by_event[event_type] += 1
            return True

    def snapshot(self) -> tuple[float, int, int, int]:
        with self._lock:
            return (
                self._last_progress,
                self._progress_count,
                len(self._markers),
                self._advance_count,
            )

    def event_snapshot(self, event_type: str) -> tuple[float, int, int, int]:
        """Return progress for one native event type without peer masking."""
        with self._lock:
            return (
                self._last_progress_by_event.get(event_type, self._last_progress),
                self._progress_count_by_event.get(event_type, 0),
                sum(1 for _symbol, kind in self._markers if kind == event_type),
                self._advance_count_by_event.get(event_type, 0),
            )


def _is_l2_market_session(now: datetime) -> bool:
    if now.weekday() >= 5:
        return False
    minute_of_day = now.hour * 60 + now.minute
    return (9 * 60 + 30 <= minute_of_day < 11 * 60 + 30) or (
        13 * 60 <= minute_of_day < 15 * 60
    )


def _shanghai_now() -> datetime:
    return datetime.now(_SHANGHAI_TZ)


class L2StallWatchdog:
    """Raise only when all tracked L2 source timestamps stop advancing."""

    def __init__(
        self,
        tracker: L2ActivityTracker,
        symbols: List[str],
        *,
        event_type: str = "orderbook",
        # Kept as a compatibility-only keyword for callers/tests during rollout.
        # L1 progress must never gate L2 stall detection.
        l1_tracker: L2ActivityTracker | None = None,
        stall_seconds: float = 60.0,
        session_grace_seconds: float = 90.0,
        monotonic: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], datetime] = _shanghai_now,
    ):
        self.tracker = tracker
        self.event_type = event_type
        self.symbols = list(symbols)
        self.stall_seconds = max(1.0, stall_seconds)
        self.session_grace_seconds = max(1.0, session_grace_seconds)
        self._monotonic = monotonic
        self._wall_clock = wall_clock
        self._session_started: float | None = None

    def check(self) -> None:
        if not self.symbols:
            return
        if not _is_l2_market_session(self._wall_clock()):
            self._session_started = None
            return

        now = self._monotonic()
        if self._session_started is None:
            self._session_started = now
            return
        if now - self._session_started < self.session_grace_seconds:
            return

        last_progress, progress_count, stream_count, _advance_count = (
            self.tracker.event_snapshot(self.event_type)
        )
        if progress_count == 0:
            # A weekday/time window alone is not a trading calendar.  When the
            # order-book stream has never produced an event, require independent
            # native L2 market activity before treating silence as a stall. This
            # prevents weekday holidays/calendar-unknown periods from entering
            # automatic recovery, without letting trade/order activity refresh
            # an order-book stream that had previously started and then stalled.
            peer_progress = sum(
                self.tracker.event_snapshot(kind)[1]
                for kind in ("l2_trade", "l2_order")
            )
            if peer_progress == 0:
                return
        stale_for = now - last_progress
        if stale_for <= self.stall_seconds:
            return
        raise QmtL2StalledError(
            "QMT L2 source-time stalled during market session: "
            f"stale_for={stale_for:.1f}s symbols={len(self.symbols)} "
            f"event_type={self.event_type} observed_streams={stream_count} "
            f"progress_count={progress_count}",
            stale_for=stale_for,
            symbol_count=len(self.symbols),
            observed_streams=stream_count,
            progress_count=progress_count,
        )


def _build_l2_event(
    symbol: str,
    key_prefix: str,
    payload,
    *,
    source: str,
    sequencer: L2EventSequencer | None = None,
) -> dict:
    ingest_ts = _now_ms()
    event_type = _L2_EVENT_TYPE_BY_KEY.get(key_prefix, key_prefix)
    context = getattr(_CALLBACK_CONTEXT, "value", None) or {}
    event = {
        "type": "l2_event",
        "symbol": symbol,
        "event_type": event_type,
        "seq": sequencer.next(symbol) if sequencer else 0,
        "source": source,
        "source_ts": _extract_source_ts_ms(payload),
        "ingest_ts": ingest_ts,
        "publish_ts": ingest_ts,
        "payload": payload,
    }
    event.update(context)
    event["event_id"] = (
        f"{event.get('producer_epoch', 'legacy')}:"
        f"{event.get('native_callback_seq', 0)}:{symbol}:{event_type}:"
        f"{event['seq']}"
    )
    return event








def _normalize_native_l1_tick(symbol: str, value: dict) -> dict:
    bid_prices = value.get("bidPrice") or []
    ask_prices = value.get("askPrice") or []
    bid_volumes = value.get("bidVol") or []
    ask_volumes = value.get("askVol") or []
    row = {
        "symbol": str(symbol),
        "last_price": value.get("lastPrice"),
        "open": value.get("open"),
        "high": value.get("high"),
        "low": value.get("low"),
        "close": value.get("lastPrice"),
        "pre_close": value.get("lastClose") or value.get("lastSettlementPrice"),
        "up_limit": value.get("upStopPrice"),
        "down_limit": value.get("downStopPrice"),
        "volume": value.get("volume"),
        "amount": value.get("amount"),
        "time": value.get("time"),
    }
    for index in range(5):
        row[f"bid{index + 1}_price"] = bid_prices[index] if index < len(bid_prices) else 0.0
        row[f"bid{index + 1}_vol"] = bid_volumes[index] if index < len(bid_volumes) else 0
        row[f"ask{index + 1}_price"] = ask_prices[index] if index < len(ask_prices) else 0.0
        row[f"ask{index + 1}_vol"] = ask_volumes[index] if index < len(ask_volumes) else 0
    return row




def make_l2_latest_callback(
    publisher: LatestFrameDatagramPublisher,
    *,
    event_sequencer: L2EventSequencer | None = None,
    activity_tracker: L2ActivityTracker | None = None,
):
    """Convert native L2 orderbooks into complete latest-only IPC frames."""

    def on_data(datas):
        if not isinstance(datas, dict):
            return
        for symbol, records in datas.items():
            values = records if isinstance(records, list) else [records]
            for record in values:
                value = _record_to_dict(record)
                if activity_tracker is not None:
                    activity_tracker.observe(str(symbol), "orderbook", value)
                event = _build_l2_event(
                    str(symbol),
                    "orderbook",
                    value,
                    source="qmt_l2_subscribe",
                    sequencer=event_sequencer,
                )
                publisher.offer(event)

    return on_data


def _native_records_to_dicts(records) -> list[dict]:
    if isinstance(records, (list, tuple)):
        values = list(records)
    elif (
        hasattr(records, "dtype")
        and getattr(records.dtype, "names", None)
        and int(getattr(records, "ndim", 0) or 0) > 0
    ):
        values = list(records)
    else:
        values = [records]
    return [dict(_record_to_dict(value)) for value in values]


def make_l2_event_stream_callback(
    publisher: L2EventStreamPublisher,
    period: str,
    *,
    activity_tracker: L2ActivityTracker | None = None,
):
    """Preserve one QMT callback batch per symbol for the strict Poller WS lanes."""

    event_types = {
        "l2quote": "orderbook",
        "l2transaction": "trade",
        "l2order": "order",
    }
    tracker_types = {
        "l2quote": "orderbook",
        "l2transaction": "l2_trade",
        "l2order": "l2_order",
    }
    if period not in event_types:
        raise ValueError(f"unsupported QMT L2 realtime period {period!r}")

    def on_data(datas):
        if not isinstance(datas, dict):
            return
        context = dict(getattr(_CALLBACK_CONTEXT, "value", None) or {})
        epoch = str(context.get("producer_epoch") or "")
        native_sequence = int(context.get("native_callback_seq") or 0)
        period_sequence = int(context.get("period_callback_seq") or 0)
        symbol_sequences = context.get("symbol_period_sequences") or {}
        for symbol, native_records in datas.items():
            normalized_symbol = str(symbol)
            records = _native_records_to_dicts(native_records)
            source_timestamps = [
                value
                for value in (_extract_source_ts_ms(record) for record in records)
                if value is not None
            ]
            if activity_tracker is not None:
                for record in records:
                    activity_tracker.observe(
                        normalized_symbol,
                        tracker_types[period],
                        record,
                    )
            callback_id = f"{epoch}:{native_sequence}:{period}"
            event = {
                "type": f"{period}_batch",
                "period": period,
                "event_type": event_types[period],
                "source": "qmt_l2_subscribe",
                "symbol": normalized_symbol,
                "producer_epoch": epoch,
                "native_callback_seq": native_sequence,
                "period_callback_seq": period_sequence,
                "symbol_period_seq": int(symbol_sequences.get(normalized_symbol) or 0),
                "callback_id": callback_id,
                "event_id": f"{callback_id}:{normalized_symbol}",
                "qmt_callback_received_ts_ns": int(
                    context.get("qmt_callback_received_ts_ns") or 0
                ),
                "qmt_callback_received_monotonic_ns": int(
                    context.get("qmt_callback_received_monotonic_ns") or 0
                ),
                "source_ts_first_ms": source_timestamps[0]
                if source_timestamps
                else None,
                "source_ts_last_ms": source_timestamps[-1]
                if source_timestamps
                else None,
                "record_count": len(records),
                "records": records,
                "realtime_enqueue_ts_ns": time.time_ns(),
            }
            publisher.offer(event)

    return on_data


def make_l1_latest_callback(
    publisher: LatestFrameDatagramPublisher,
    *,
    event_sequencer: L2EventSequencer | None = None,
    activity_tracker: L2ActivityTracker | None = None,
):
    """Convert native L1 ticks into complete latest-only IPC frames."""

    def on_data(datas):
        if not isinstance(datas, dict):
            return
        for symbol, records in datas.items():
            values = records if isinstance(records, list) else [records]
            for record in values:
                native_value = _record_to_dict(record)
                row = _normalize_native_l1_tick(str(symbol), native_value)
                if not (row.get("last_price") or row.get("open")):
                    continue
                if activity_tracker is not None:
                    activity_tracker.observe(str(symbol), "quote", row)
                event = _build_l2_event(
                    str(symbol),
                    "quote",
                    row,
                    source="qmt_l1_subscribe",
                    sequencer=event_sequencer,
                )
                event["type"] = "l1_event"
                publisher.offer(event)

    return on_data


def combine_callbacks(*callbacks, callback_monitor: QmtCallbackMonitor | None = None):
    """Run multiple QMT callbacks without letting one sink break the others."""

    active = [cb for cb in callbacks if cb is not None]

    def on_data(datas):
        for cb in active:
            try:
                cb(datas)
            except Exception as exc:
                if callback_monitor is not None:
                    callback_monitor.record_error(
                        getattr(cb, "__name__", "l2_sink"),
                        exc,
                    )
                logger.warning("L2 callback failed: %s", getattr(cb, "__name__", cb), exc_info=True)

    return on_data


def make_l2_native_first_callback(
    period: str,
    *downstream_callbacks,
    stop_event: threading.Event | None = None,
    callback_monitor: QmtCallbackMonitor | None = None,
    realtime_dispatcher: RealtimeCallbackDispatcher | None = None,
):
    """Admit one native push into independent realtime and cold-handoff branches."""

    active = [callback for callback in downstream_callbacks if callback is not None]

    def on_data(datas):
        # Callback admission belongs to _CallbackGate.  Once the gate has
        # counted a callback as active, stop_event may be set concurrently to
        # begin draining; checking it again here would silently discard that
        # already-admitted Native payload.  The gate still rejects callbacks
        # arriving after shutdown starts.
        if realtime_dispatcher is not None:
            def _deliver(payload):
                for callback in active:
                    try:
                        callback(payload)
                    except Exception as exc:
                        if callback_monitor is not None:
                            callback_monitor.record_error(
                                getattr(callback, "__name__", "realtime_sink"), exc
                            )
                        logger.warning(
                            "QMT realtime latest-frame conversion failed: %s",
                            getattr(callback, "__name__", callback),
                            exc_info=True,
                        )

            realtime_dispatcher.dispatch(
                _deliver if active else None,
                datas,
                period=period,
            )
            return

        for callback in active:
            try:
                callback(datas)
            except Exception as exc:
                if callback_monitor is not None:
                    callback_monitor.record_error(
                        getattr(callback, "__name__", "l2_sink"),
                        exc,
                    )
                logger.exception(
                    "L2 downstream callback failed after native commit: %s",
                    getattr(callback, "__name__", callback),
                )

    return on_data










def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        logger.warning("Invalid integer env %s=%r, using %d", name, value, default)
        return default


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")




def _env_list(name: str, default: list[str]) -> list[str]:
    value = os.getenv(name)
    if value is None or value == "":
        return list(default)
    return [item.strip() for item in value.split(",") if item.strip()]


_QMT_L2_ACCOUNT_SYMBOL_LIMIT = 10


def _select_l2_watchlist(watchlist: List[str]) -> List[str]:
    requested = _env_int("QMT_L2_MAX_SYMBOLS", _QMT_L2_ACCOUNT_SYMBOL_LIMIT)
    limit = min(_QMT_L2_ACCOUNT_SYMBOL_LIMIT, max(1, requested))
    if requested != limit:
        logger.warning(
            "QMT_L2_MAX_SYMBOLS=%d 超出允许范围，已限制为 %d",
            requested,
            limit,
        )
    unique_watchlist = list(dict.fromkeys(watchlist))
    configured_symbols = list(
        dict.fromkeys(symbol.upper() for symbol in _env_list("QMT_L2_SYMBOLS", []))
    )
    if configured_symbols:
        unknown_symbols = [
            symbol for symbol in configured_symbols if symbol not in unique_watchlist
        ]
        if unknown_symbols:
            raise QmtPollerStartupError(
                "QMT_L2_SYMBOLS must be a subset of data_source.qmt_watchlist; "
                f"unknown={unknown_symbols}"
            )
        if len(configured_symbols) > limit:
            raise QmtPollerStartupError(
                f"QMT_L2_SYMBOLS contains {len(configured_symbols)} symbols, "
                f"exceeding effective L2 limit {limit}"
            )
        logger.info("Using explicit QMT L2 watchlist: %s", configured_symbols)
        return configured_symbols

    selected = unique_watchlist[:limit]
    if len(watchlist) > len(selected):
        logger.warning(
            "QMT L1 保留 %d 只；L2 按账号配额仅选择前 %d 只，未选 L2=%s",
            len(watchlist),
            len(selected),
            watchlist[len(selected):],
        )
    return selected


def _watchdog_event_for_recovery(reason: BaseException) -> tuple[str, str, dict, dict]:
    if isinstance(reason, QmtL2StalledError):
        return (
            "m1.qmt.l2_source_stalled",
            "QMT L2 原生 source-time 在交易时段停滞",
            {"feed": "l2"},
            {
                "exception_type": type(reason).__name__,
                "stale_for_seconds": reason.stale_for,
                "symbol_count": reason.symbol_count,
                "observed_streams": reason.observed_streams,
                "progress_count": reason.progress_count,
            },
        )
    if isinstance(reason, QmtL2SubscriptionCircuitOpenError):
        return (
            "m1.qmt.subscription_circuit_open",
            "QMT L2 subscription circuit is open",
            {"feed": "l2", "guard": "subscription_circuit"},
            {
                "exception_type": type(reason).__name__,
                "actual": reason.actual,
                "expected": reason.expected,
                "symbols": reason.symbols,
                "circuit_entries": reason.circuit_entries,
            },
        )
    if isinstance(reason, QmtL2SubscriptionError):
        return (
            "m1.qmt.subscription_incomplete",
            "QMT L2 必需订阅不完整",
            {"feed": "l2"},
            {
                "exception_type": type(reason).__name__,
                "actual": reason.actual,
                "expected": reason.expected,
                "symbols": reason.symbols,
            },
        )
    if isinstance(reason, QmtShutdownTimeoutError):
        return (
            "m1.qmt.shutdown_timeout",
            "QMT native adapter shutdown exceeded its deadline",
            {"resource": "qmt_adapter"},
            {"exception_type": type(reason).__name__},
        )
    if isinstance(reason, QmtCallbackDrainTimeoutError):
        return (
            "m1.qmt.callback_drain_timeout",
            "QMT native callbacks did not drain before shutdown",
            {"callback": "native_l2"},
            {"exception_type": type(reason).__name__},
        )
    if isinstance(reason, QmtPortOrphanedError):
        return (
            "m1.qmt.port_orphaned",
            "QMT xtdatacenter port remained occupied after shutdown",
            {"host": _QMT_SDK_INIT_HOST, "port": _QMT_SDK_INIT_PORT},
            {"exception_type": type(reason).__name__},
        )
    if isinstance(reason, QmtPollerThreadExitedError):
        if "qmt-sdk-run" in reason.thread_names:
            return (
                "m1.qmt.sdk_run_thread_exited",
                "QMT xtdata.run thread exited unexpectedly",
                {"thread": "qmt-sdk-run"},
                {
                    "exception_type": type(reason).__name__,
                    "threads": reason.thread_names,
                },
            )
        if "tick-persistence-sink" in reason.thread_names:
            return (
                "m1.qmt.tick_sink_exited",
                "QMT tick persistence worker exited unexpectedly",
                {"sink": "tick_persistence"},
                {
                    "exception_type": type(reason).__name__,
                    "threads": reason.thread_names,
                },
            )
        return (
            "m1.qmt.worker_exited",
            "QMT Poller 必需线程意外退出",
            {"threads": reason.thread_names},
            {
                "exception_type": type(reason).__name__,
                "threads": reason.thread_names,
            },
        )
    return (
        "m1.qmt.recovery_required",
        "QMT Poller 触发受控恢复",
        {"process": "qmt_poller"},
        {"exception_type": type(reason).__name__},
    )


def _default_watchdog_scope(event_code: str) -> dict:
    if event_code in {"m1.qmt.l2_source_stalled", "m1.qmt.subscription_incomplete"}:
        return {"feed": "l2"}
    if event_code == "m1.qmt.subscription_circuit_open":
        return {"feed": "l2", "guard": "subscription_circuit"}
    if event_code == "m1.qmt.sdk_run_thread_exited":
        return {"thread": "qmt-sdk-run"}
    if event_code == "m1.qmt.tick_sink_exited":
        return {"sink": "tick_persistence"}
    if event_code == "m1.qmt.shutdown_timeout":
        return {"resource": "qmt_adapter"}
    if event_code == "m1.qmt.callback_drain_timeout":
        return {"callback": "native_l2"}
    if event_code in {"m1.qmt.callback_error_storm", "m1.qmt.callback_blocked"}:
        return {"callback": "native_l2"}
    if event_code == "m1.qmt.port_orphaned":
        return {"host": _QMT_SDK_INIT_HOST, "port": _QMT_SDK_INIT_PORT}
    return {"process": "qmt_poller"}


def _watchdog_severity_for_event(event_code: str) -> str:
    if event_code in {
        "m1.qmt.restart_attempt",
        "m1.qmt.tick_sink_queue_high",
    }:
        return "warning"
    if event_code == "m1.qmt.callback_error_storm":
        return "error"
    return "critical"


def _report_watchdog_recovered(
    reporter,
    *,
    event_code: str,
    scope: dict,
    stable_seconds: int,
) -> bool:
    return safe_watchdog_transition(
        reporter,
        event_code=event_code,
        firing=False,
        severity=_watchdog_severity_for_event(event_code),
        summary="QMT Poller 源数据与 Redis 发布已稳定恢复",
        scope=scope,
        evidence={
            "stable_seconds": stable_seconds,
            "subscriptions_complete": True,
            "source_and_publish_advanced": True,
        },
        impact="L2 行情、Redis 快照与 WS 链路可继续使用",
        automatic_action="结束本次 incident 并继续心跳监控",
        runbook_url=os.getenv("QMT_WATCHDOG_RUNBOOK_URL", ""),
    )


def _watchdog_recovery_events_from_environment() -> list[tuple[str, dict]]:
    """Restore incident identities carried across a controlled ``exec``.

    Incident identity includes both ``event_code`` and ``scope``.  Keeping the
    exact scope allows the new process to close the incident opened by the old
    process once source and Redis publication have both remained healthy.
    """

    event_codes = list(
        dict.fromkeys(
            value.strip()
            for value in os.getenv("QMT_WATCHDOG_RECOVERY_EVENT_CODES", "").split(",")
            if value.strip()
        )
    )
    try:
        raw_scopes = json.loads(os.getenv("QMT_WATCHDOG_RECOVERY_SCOPES_JSON", "{}"))
    except (TypeError, ValueError, json.JSONDecodeError):
        raw_scopes = {}
    if not isinstance(raw_scopes, dict):
        raw_scopes = {}

    events: list[tuple[str, dict]] = []
    for event_code in event_codes:
        scope = raw_scopes.get(event_code)
        if not isinstance(scope, dict) or not scope:
            scope = _default_watchdog_scope(event_code)
        events.append((event_code, scope))
    return events


_QMT_CONTROLLED_RECOVERY_EVENT_CODES = frozenset(
    {
        "m1.qmt.l2_source_stalled",
        "m1.qmt.subscription_incomplete",
        "m1.qmt.subscription_circuit_open",
        "m1.qmt.sdk_run_thread_exited",
        "m1.qmt.tick_sink_exited",
        "m1.qmt.worker_exited",
        "m1.qmt.recovery_required",
        "m1.qmt.restart_attempt",
        "m1.qmt.restart_throttled",
        "m1.qmt.shutdown_timeout",
        "m1.qmt.callback_drain_timeout",
        "m1.qmt.port_orphaned",
    }
)


def _watchdog_recovery_events(reporter) -> list[tuple[str, dict]]:
    """Merge controlled-exec intent with persisted active QMT incidents.

    A systemd restart does not retain the environment of the crashed process.
    Rebuilding the bounded recovery set from the reporter's fsync state closes
    the crash window between accepting and durably publishing RECOVERED.
    """

    events = _watchdog_recovery_events_from_environment()
    try:
        persisted = reporter.active_incidents(_QMT_CONTROLLED_RECOVERY_EVENT_CODES)
    except Exception:
        logger.warning("QMT watchdog active-state recovery scan failed", exc_info=True)
        persisted = ()
    seen = {
        (event_code, json.dumps(scope, ensure_ascii=False, sort_keys=True))
        for event_code, scope in events
    }
    for event_code, scope in persisted:
        identity = (event_code, json.dumps(scope, ensure_ascii=False, sort_keys=True))
        if identity not in seen:
            events.append((event_code, scope))
            seen.add(identity)
    return events


def _watchdog_recovery_was_delivered(reporter, event_code: str, scope: dict) -> bool:
    try:
        return bool(reporter.transition_was_delivered(event_code, False, scope))
    except (AttributeError, TypeError):
        return False


def _report_recovery_required(reason: BaseException, cleanup_error: BaseException | None = None) -> str:
    event_code, summary, scope, evidence = _watchdog_event_for_recovery(reason)
    if cleanup_error is not None:
        evidence = {
            **evidence,
            "cleanup_error_type": type(cleanup_error).__name__,
        }
    safe_watchdog_transition(
        _ACTIVE_WATCHDOG_REPORTER,
        event_code=event_code,
        firing=True,
        severity="critical",
        summary=summary,
        scope=scope,
        evidence=evidence,
        impact="L2 行情、Redis 快照、WS 与 Tick 归档可能停止更新",
        automatic_action="按既有有界清理顺序释放 QMT 资源后 exec 重启",
        runbook_url=os.getenv("QMT_WATCHDOG_RUNBOOK_URL", ""),
    )
    return event_code


def _report_cleanup_watchdog_failures(error: BaseException) -> list[str]:
    failures = error.failures if isinstance(error, QmtPollerCleanupError) else [error]
    return [_report_recovery_required(failure) for failure in failures]


def _restart_current_process(reason: BaseException) -> None:
    """Compatibility shim: request replacement by the external supervisor."""
    if not _env_bool("QMT_L2_AUTO_RECOVERY_ENABLED", True):
        raise reason

    now_ms = int(time.time() * 1000)
    window_seconds = max(60, _env_int("QMT_L2_RESTART_WINDOW_SECONDS", 600))
    max_attempts = max(1, _env_int("QMT_L2_RESTART_MAX_ATTEMPTS", 5))
    base_delay = max(1, _env_int("QMT_L2_RESTART_BASE_DELAY_SECONDS", 3))
    max_delay = min(60, max(base_delay, _env_int("QMT_L2_RESTART_MAX_DELAY_SECONDS", 60)))

    try:
        window_started_ms = int(os.getenv("QMT_L2_RESTART_WINDOW_STARTED_MS", "0"))
        attempts = int(os.getenv("QMT_L2_RESTART_ATTEMPTS", "0"))
    except ValueError:
        window_started_ms = 0
        attempts = 0
    if window_started_ms <= 0 or now_ms - window_started_ms > window_seconds * 1000:
        window_started_ms = now_ms
        attempts = 0

    attempts += 1
    throttled = attempts > max_attempts
    if throttled:
        # Never silently leave the tmux service down. Throttle a repeated outage and
        # start a fresh recovery window after the maximum burst has been reached.
        delay = max_delay
        window_started_ms = now_ms
        attempts = 1
        logger.critical(
            "QMT L2 auto-recovery exceeded %d attempts/%ds; throttling for %ds",
            max_attempts,
            window_seconds,
            delay,
        )
    else:
        delay = min(max_delay, base_delay * (2 ** (attempts - 1)))

    reason_event_code, _summary, reason_scope, _evidence = _watchdog_event_for_recovery(reason)
    safe_watchdog_transition(
        _ACTIVE_WATCHDOG_REPORTER,
        event_code="m1.qmt.restart_attempt",
        firing=True,
        severity="warning",
        summary="QMT Poller 将执行受控重启",
        scope={"process": "qmt_poller"},
        evidence={
            "reason_event_code": reason_event_code,
            "reason_type": type(reason).__name__,
            "attempt": attempts,
            "max_attempts": max_attempts,
            "delay_seconds": delay,
            "window_seconds": window_seconds,
        },
        impact="重启窗口内 L2 实时行情暂停",
        automatic_action=f"等待 {delay}s 后 exec 新 QMT Poller 进程",
        runbook_url=os.getenv("QMT_WATCHDOG_RUNBOOK_URL", ""),
    )
    if throttled:
        safe_watchdog_transition(
            _ACTIVE_WATCHDOG_REPORTER,
            event_code="m1.qmt.restart_throttled",
            firing=True,
            severity="critical",
            summary="QMT Poller 自恢复超过窗口上限，已节流",
            scope={"process": "qmt_poller"},
            evidence={
                "max_attempts": max_attempts,
                "window_seconds": window_seconds,
                "delay_seconds": delay,
                "reason_event_code": reason_event_code,
            },
            impact="L2 行情停止时间延长，需要人工检查 QMT/native 环境",
            automatic_action="保留低频 exec 自恢复并通知值班人员",
            runbook_url=os.getenv("QMT_WATCHDOG_RUNBOOK_URL", ""),
        )

    env = os.environ.copy()
    env["QMT_L2_RESTART_WINDOW_STARTED_MS"] = str(window_started_ms)
    env["QMT_L2_RESTART_ATTEMPTS"] = str(attempts)
    recovery_codes = [reason_event_code, "m1.qmt.restart_attempt"]
    if throttled:
        recovery_codes.append("m1.qmt.restart_throttled")
    env["QMT_WATCHDOG_RECOVERY_EVENT_CODES"] = ",".join(dict.fromkeys(recovery_codes))
    recovery_scopes = {
        reason_event_code: reason_scope,
        "m1.qmt.restart_attempt": {"process": "qmt_poller"},
    }
    if throttled:
        recovery_scopes["m1.qmt.restart_throttled"] = {"process": "qmt_poller"}
    env["QMT_WATCHDOG_RECOVERY_SCOPES_JSON"] = json.dumps(
        recovery_scopes,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    argv = [
        sys.executable,
        "-m",
        "quant.data_platform.services.qmt_poller",
        *sys.argv[1:],
    ]
    logger.critical(
        "QMT L2 controlled recovery: reason=%s attempt=%d delay=%ds argv=%s",
        reason,
        attempts,
        delay,
        argv,
    )
    # Kept for compatibility with older direct callers.  The SDK process must
    # exit so the kernel releases every C-extension thread and file descriptor.
    safe_watchdog_close(_ACTIVE_WATCHDOG_REPORTER)
    raise SystemExit(QMT_RECOVERY_EXIT_CODE)


# ── 默认宽基指数代码 ──
_MARKET_INDICES = ["000300.SH", "000016.SH", "000905.SH"]








_SECTOR_LIST = ["000300.SH", "000016.SH", "000905.SH"]  # QMT 用指数代码非中文名












def main():
    _set_active_watchdog_reporter(None)
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev")
    parser.add_argument("--config-dir", default="/opt/quant-platform/config")
    args = parser.parse_args()

    instance_lock = None
    try:
        instance_lock = _acquire_qmt_poller_lock()
        _ensure_qmt_sdk_init_port_available()
    except QmtPollerStartupError as exc:
        if instance_lock is not None:
            instance_lock.close()
        logger.error("QMT Poller 启动拒绝: %s", exc)
        raise SystemExit(QMT_RECOVERY_EXIT_CODE) from None

    cleanup = ExitStack()
    stop_event = threading.Event()
    if instance_lock is not None:
        cleanup.callback(_safe_cleanup, "single-instance lock", instance_lock.close)
    run_error: BaseException | None = None
    cleanup_error: BaseException | None = None
    result = None
    try:
        restore_signals = _install_shutdown_handlers(stop_event)
        cleanup.callback(_safe_cleanup, "signal handlers", restore_signals)
        result = _run_poller(args, cleanup, stop_event)
    except BaseException as exc:
        run_error = exc
    try:
        cleanup.close()
    except BaseException as exc:
        cleanup_error = exc

    if isinstance(run_error, QmtPollerRecoveryRequired):
        if cleanup_error is not None:
            logger.critical(
                "QMT L2 recovery cleanup was incomplete; replacing the whole process: %s",
                cleanup_error,
                exc_info=(type(cleanup_error), cleanup_error, cleanup_error.__traceback__),
            )
        _report_recovery_required(run_error, cleanup_error)
        if cleanup_error is not None:
            _report_cleanup_watchdog_failures(cleanup_error)
        safe_watchdog_close(_ACTIVE_WATCHDOG_REPORTER)
        _set_active_watchdog_reporter(None)
        logger.critical(
            "QMT Receiver requires a fresh process; exiting for external supervisor: %s",
            run_error,
        )
        return QMT_RECOVERY_EXIT_CODE
    try:
        if cleanup_error is not None:
            _report_cleanup_watchdog_failures(cleanup_error)
            raise cleanup_error
        if run_error is not None:
            raise run_error.with_traceback(run_error.__traceback__)
        return result
    finally:
        safe_watchdog_close(_ACTIVE_WATCHDOG_REPORTER)
        _set_active_watchdog_reporter(None)


def _run_poller(args, cleanup: ExitStack, stop_event: threading.Event):
    from quant.data_platform.sources.qmt_adapter import QMTAdapter
    from quant.shared.config import get_config

    config = get_config(args.env, config_dir=args.config_dir)
    ds = config.data_source
    watchlist = ds.qmt_watchlist or ["000001.SZ"]
    l2_watchlist = _select_l2_watchlist(watchlist)

    if stop_event.is_set():
        return

    runtime = _PollerRuntime(stop_event)
    cleanup.callback(runtime.close)
    runtime.sdk_initialization_attempted = True
    adapter = QMTAdapter(
        sdk_path=ds.qmt_sdk_path,
        token=ds.qmt_token,
        subscription_retry_base_seconds=max(
            1,
            _env_int("QMT_L2_SUBSCRIPTION_RETRY_BASE_SECONDS", 1),
        ),
        subscription_retry_max_seconds=max(
            1,
            _env_int("QMT_L2_SUBSCRIPTION_RETRY_MAX_SECONDS", 30),
        ),
        subscription_circuit_failures=max(
            1,
            _env_int("QMT_L2_SUBSCRIPTION_CIRCUIT_FAILURES", 5),
        ),
        subscription_circuit_cooldown_seconds=max(
            1,
            _env_int("QMT_L2_SUBSCRIPTION_CIRCUIT_COOLDOWN_SECONDS", 300),
        ),
    )
    runtime.adapter = adapter

    def _make_redis(cfg, db):
        import redis as rd
        k = dict(host=cfg.redis.host, port=cfg.redis.port,
                 password=cfg.redis.password, db=db, decode_responses=True,
                 socket_connect_timeout=max(1, _env_int("QMT_REDIS_CONNECT_TIMEOUT_SECONDS", 2)),
                 socket_timeout=max(1, _env_int("QMT_REDIS_SOCKET_TIMEOUT_SECONDS", 2)))
        if cfg.redis.username:
            k["username"] = cfg.redis.username
        return rd.Redis(**k)

    health_state = QmtHealthState(args.env)
    health_state.set_callback_monitor(runtime.callback_monitor)
    reporter_redis = _make_redis(config, config.redis.db)
    logger.info("QMT watchdog Redis: %s db=%d", config.redis.host, config.redis.db)

    heartbeat_interval = max(
        1,
        _env_int(
            "QMT_WATCHDOG_HEARTBEAT_INTERVAL_SECONDS",
            _env_int(
                "QMT_HEARTBEAT_INTERVAL_SECONDS",
                _env_int("WATCHDOG_HEARTBEAT_INTERVAL_SECONDS", 5),
            ),
        ),
    )
    heartbeat_ttl = max(
        heartbeat_interval * 3,
        _env_int(
            "QMT_WATCHDOG_HEARTBEAT_TTL_SECONDS",
            _env_int(
                "QMT_HEARTBEAT_TTL_SECONDS",
                _env_int("WATCHDOG_HEARTBEAT_TTL_SECONDS", 20),
            ),
        ),
    )
    watchdog_reporter = create_qmt_watchdog_reporter(
        args.env,
        redis_client=reporter_redis,
        heartbeat_ttl_seconds=heartbeat_ttl,
    )
    _set_active_watchdog_reporter(watchdog_reporter)

    l2_event_sequencer = L2EventSequencer()
    l2_activity_tracker = L2ActivityTracker()
    l1_activity_tracker = L2ActivityTracker()
    health_state.set_source_tracker("l2", l2_activity_tracker)
    health_state.set_source_tracker("l1", l1_activity_tracker)

    # Canonical selected quotes keep the latest-frame lane; the three strict
    # Poller L2 routes use independent FIFO Unix streams so transaction/order
    # callback batches are never coalesced.  Cold storage is a separate
    # service: it can degrade, restart or recover historical WALs without
    # delaying this QMT process or any realtime WS lane.
    latest_frame_publisher = LatestFrameDatagramPublisher(environment=args.env)
    latest_frame_publisher.start()
    runtime.latest_frame_publisher = latest_frame_publisher
    l2_event_publisher = L2EventStreamPublisher(environment=args.env)
    l2_event_publisher.start()
    runtime.l2_event_publisher = l2_event_publisher
    health_state.set_realtime_sink(l2_event_publisher)
    realtime_dispatcher = RealtimeCallbackDispatcher(fatal_callback=runtime.set_fatal_error)
    realtime_dispatcher.start()
    runtime.realtime_dispatcher = realtime_dispatcher
    cb_l2quote = runtime.callback_gate.wrap(
        make_l2_native_first_callback(
            "l2quote",
            make_l2_latest_callback(
                latest_frame_publisher,
                event_sequencer=l2_event_sequencer,
                activity_tracker=l2_activity_tracker,
            ),
            make_l2_event_stream_callback(
                l2_event_publisher,
                "l2quote",
                activity_tracker=l2_activity_tracker,
            ),
            stop_event=stop_event,
            callback_monitor=runtime.callback_monitor,
            realtime_dispatcher=realtime_dispatcher,
        )
    )
    cb_l2order = runtime.callback_gate.wrap(
        make_l2_native_first_callback(
            "l2order",
            make_l2_event_stream_callback(
                l2_event_publisher,
                "l2order",
                activity_tracker=l2_activity_tracker,
            ),
            stop_event=stop_event,
            callback_monitor=runtime.callback_monitor,
            realtime_dispatcher=realtime_dispatcher,
        )
    )
    cb_l2transaction = runtime.callback_gate.wrap(
        make_l2_native_first_callback(
            "l2transaction",
            make_l2_event_stream_callback(
                l2_event_publisher,
                "l2transaction",
                activity_tracker=l2_activity_tracker,
            ),
            stop_event=stop_event,
            callback_monitor=runtime.callback_monitor,
            realtime_dispatcher=realtime_dispatcher,
        )
    )
    cb_l1 = runtime.callback_gate.wrap(
        make_l2_native_first_callback(
            "tick",
            make_l1_latest_callback(
                latest_frame_publisher,
                event_sequencer=L2EventSequencer(),
                activity_tracker=l1_activity_tracker,
            ),
            stop_event=stop_event,
            callback_monitor=runtime.callback_monitor,
            realtime_dispatcher=realtime_dispatcher,
        )
    )

    expected_subscriptions = len(l2_watchlist) * 3
    subscription_health: dict = {}
    subscription_attempt_limit = min(
        20,
        max(1, _env_int("QMT_L2_SUBSCRIPTION_CIRCUIT_FAILURES", 5)),
    )
    n = 0
    for subscription_attempt in range(1, subscription_attempt_limit + 1):
        n = adapter.subscribe_l2(
            l2_watchlist,
            cb_l2quote=cb_l2quote,
            cb_l2order=cb_l2order,
            cb_l2transaction=cb_l2transaction,
        )
        snapshot_subscription_health = getattr(adapter, "subscription_health_snapshot", None)
        if callable(snapshot_subscription_health):
            try:
                subscription_health = dict(snapshot_subscription_health())
            except Exception:
                logger.warning("QMT subscription circuit snapshot failed", exc_info=True)
                subscription_health = {}
        if n == expected_subscriptions or subscription_health.get("circuit_open_count"):
            break
        if subscription_attempt >= subscription_attempt_limit:
            break
        retry_delays = [
            max(0.0, float(entry.get("retry_in_seconds") or 0.0))
            for entry in subscription_health.get("failures", [])
            if isinstance(entry, dict) and not entry.get("circuit_open")
        ]
        retry_delay = min(retry_delays, default=0.1)
        logger.warning(
            "QMT L2 subscriptions incomplete; bounded retry %d/%d in %.1fs",
            subscription_attempt,
            subscription_attempt_limit,
            retry_delay,
        )
        if _wait_or_stop(stop_event, retry_delay):
            runtime.stop_requested_or_raise()
            return
    health_state.set_subscriptions(
        actual=n,
        expected=expected_subscriptions,
        symbols=l2_watchlist,
        periods_per_symbol=3,
    )
    logger.info("L2 native subscriptions: %d/%d symbols=%s", n, expected_subscriptions, l2_watchlist)
    if n != expected_subscriptions:
        circuit_entries = [
            entry
            for entry in subscription_health.get("failures", [])
            if isinstance(entry, dict) and entry.get("circuit_open")
        ]
        if circuit_entries:
            raise QmtL2SubscriptionCircuitOpenError(
                f"QMT L2 subscription circuit open: {n}/{expected_subscriptions}; "
                f"open={len(circuit_entries)}",
                actual=n,
                expected=expected_subscriptions,
                symbols=l2_watchlist,
                circuit_entries=circuit_entries,
            )
        raise QmtL2SubscriptionError(
            f"QMT L2 required subscriptions incomplete: {n}/{expected_subscriptions}; "
            f"symbols={l2_watchlist}",
            actual=n,
            expected=expected_subscriptions,
            symbols=l2_watchlist,
        )

    l1_subscription_count = adapter.subscribe_l1(watchlist, cb_l1)
    if l1_subscription_count != len(watchlist):
        raise QmtL2SubscriptionError(
            "QMT native L1 fallback subscriptions incomplete: "
            f"{l1_subscription_count}/{len(watchlist)}",
            actual=l1_subscription_count,
            expected=len(watchlist),
            symbols=watchlist,
        )
    logger.info("L1 native subscriptions: %d/%d", l1_subscription_count, len(watchlist))

    runtime.poll_threads = []
    health_state.register_thread(
        "qmt-sdk-run",
        lambda: getattr(adapter, "_run_thread", None),
        required=True,
    )
    heartbeat_publisher = QmtHeartbeatPublisher(
        watchdog_reporter,
        health_state,
        interval_seconds=heartbeat_interval,
        stop_event=stop_event,
    )
    runtime.heartbeat_publisher = heartbeat_publisher
    heartbeat_publisher.start()

    stall_seconds = max(5, _env_int("QMT_L2_STALL_SECONDS", 60))
    l2_watchdog = L2StallWatchdog(
        l2_activity_tracker,
        l2_watchlist,
        event_type="orderbook",
        stall_seconds=stall_seconds,
        session_grace_seconds=max(5, _env_int("QMT_L2_SESSION_GRACE_SECONDS", 90)),
    )

    recovery_events = _watchdog_recovery_events(watchdog_reporter)
    recovery_baseline = health_state.recovery_counters()
    recovery_healthy_since: float | None = None
    recovery_stable_seconds = max(
        1,
        _env_int(
            "QMT_WATCHDOG_RECOVERY_STABLE_SECONDS",
            _env_int("QMT_ALERT_RECOVERY_STABLE_SECONDS", 60),
        ),
    )
    recovery_max_stale_seconds = max(
        2,
        _env_int("QMT_WATCHDOG_RECOVERY_MAX_STALE_SECONDS", min(stall_seconds, 15)),
    )

    # 主线程不进入 SDK/Redis 调用，确保 SIGTERM 总能进入有界清理流程。
    while not stop_event.wait(1.0):
        runtime.raise_if_failed()
        stopped = health_state.dead_required_threads()
        if stopped:
            raise QmtPollerThreadExitedError(stopped)
        l2_watchdog.check()
        if recovery_events:
            if health_state.recovery_is_healthy(
                recovery_baseline,
                max_stale_seconds=recovery_max_stale_seconds,
                require_archive_progress=False,
            ):
                if recovery_healthy_since is None:
                    recovery_healthy_since = time.monotonic()
                elif time.monotonic() - recovery_healthy_since >= recovery_stable_seconds:
                    pending_recovery_events: list[tuple[str, dict]] = []
                    for event_code, recovery_scope in recovery_events:
                        if not _watchdog_recovery_was_delivered(
                            watchdog_reporter, event_code, recovery_scope
                        ):
                            _report_watchdog_recovered(
                                watchdog_reporter,
                                event_code=event_code,
                                scope=recovery_scope,
                                stable_seconds=recovery_stable_seconds,
                            )
                        if not _watchdog_recovery_was_delivered(
                            watchdog_reporter, event_code, recovery_scope
                        ):
                            pending_recovery_events.append((event_code, recovery_scope))
                    recovery_events = pending_recovery_events
                    if recovery_events:
                        # Keep only unaccepted incident identities so a full
                        # producer queue or a not-yet-started reporter cannot
                        # silently lose the terminal RECOVERED transition.
                        os.environ["QMT_WATCHDOG_RECOVERY_EVENT_CODES"] = ",".join(
                            event_code for event_code, _scope in recovery_events
                        )
                        os.environ["QMT_WATCHDOG_RECOVERY_SCOPES_JSON"] = json.dumps(
                            {
                                event_code: recovery_scope
                                for event_code, recovery_scope in recovery_events
                            },
                            ensure_ascii=False,
                            sort_keys=True,
                        )
                    else:
                        os.environ.pop("QMT_WATCHDOG_RECOVERY_EVENT_CODES", None)
                        os.environ.pop("QMT_WATCHDOG_RECOVERY_SCOPES_JSON", None)
            else:
                recovery_healthy_since = None

    runtime.raise_if_failed()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    raise SystemExit(main())
