"""Production QMT market-data binding.

The vendor package is imported only from :meth:`XtQuantMarketDataClient.connect`,
after the role service has acquired its persistent owner lease and generation.
There is deliberately no dry-run mode and no alternate SDK entry point.
"""

from __future__ import annotations

import base64
from contextlib import nullcontext
import hashlib
import importlib
import importlib.metadata
import itertools
import json
import math
import os
import queue
import site
import sysconfig
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Mapping

from realtime.poller_owner.replay_callback_adapter import (
    load_subscription_parity_manifest,
)
from realtime.fast_ingress.python.native_ring import NativeObjectRing
from realtime.providers.qmt.split_callback_queue import CallbackGap, SplitCallbackQueue
from realtime.providers.callback_adapter import ProviderCallback, PublicationGate
from realtime.providers.qmt.adapter import QmtCallbackAdapter
from realtime.providers.qmt.normalizer import (
    QMT_CALLBACK_ENCODING,
    QMT_CALLBACK_FIELD_REVISION,
)
from realtime.providers.qmt.vendor_identity import (
    VendorRuntimeIdentityError,
    vendor_runtime_sha256,
)
from realtime.providers.qmt.sdk_owner import QmtOwnerActivation, QmtSdkOwner
from realtime.providers.sdk_client import (
    SdkSessionDescriptor,
    SdkSubscription,
    SourceSdkClient,
)
from realtime.streaming.contracts import FeedKind


_LANE_TO_FEED = {
    "l1tick": FeedKind.L1_TICK,
    "l2quote": FeedKind.L2_QUOTE,
    "l2order": FeedKind.L2_ORDER,
    "l2transaction": FeedKind.L2_TRANSACTION,
}
_FEED_TO_PERIOD = {
    FeedKind.L1_TICK: "tick",
    FeedKind.L2_QUOTE: "l2quote",
    FeedKind.L2_ORDER: "l2order",
    FeedKind.L2_TRANSACTION: "l2transaction",
}
_PROVIDER_API = "xtquant.xtdata.v1"


class RealQmtBindingError(RuntimeError):
    """The approved real SDK binding cannot start or publish safely."""


@dataclass(frozen=True)
class _SubscriptionTarget:
    subscription_id: str
    symbol: str
    feed: FeedKind
    depth: int


@dataclass(frozen=True)
class _ApprovedPlan:
    manifest_hash: str
    subscription: SdkSubscription
    targets: tuple[_SubscriptionTarget, ...]


@dataclass(frozen=True)
class _FrozenVendorEvent:
    target: _SubscriptionTarget
    feed_sequence: int
    received_at_utc_ns: int
    received_at_mono_ns: int
    vendor_record: Mapping[str, object]
    enqueued_at_mono_ns: int = 0
    native_callback_seq: int = 0
    period_callback_seq: int = 0
    symbol_period_seq: int = 0
    native_batch_record_index: int = 0
    native_batch_record_count: int = 1
    native_callback_symbol_index: int = 0
    native_callback_symbol_count: int = 1


@dataclass(frozen=True)
class QmtCallbackSnapshot:
    callback_offered_total: int
    callback_accepted_total: int
    callback_overflow_total: int
    callback_consecutive_overflow: int
    callback_queue_depth: int
    callback_queue_capacity: int
    callback_last_received_mono_ns: int
    callback_max_queue_delay_ns: int
    callback_enqueue_latency_samples_total: int
    callback_enqueue_latency_over_500us_total: int
    callback_enqueue_latency_over_1ms_total: int
    callback_enqueue_latency_over_2ms_total: int
    callback_enqueue_latency_max_ns: int
    queue_wait_latency_samples_total: int
    queue_wait_latency_over_500us_total: int
    queue_wait_latency_over_1ms_total: int
    queue_wait_latency_over_2ms_total: int
    queue_wait_latency_max_ns: int
    source_prepare_latency_samples_total: int
    source_prepare_latency_over_500us_total: int
    source_prepare_latency_over_1ms_total: int
    source_prepare_latency_over_2ms_total: int
    source_prepare_latency_max_ns: int
    sdk_run_thread_alive: bool
    sdk_run_failed: bool
    active_subscription_count: int
    sdk_subscription_handle_count: int
    callback_split_lanes_enabled: int = 0
    callback_l1_queue_depth: int = 0
    callback_l2_queue_depth: int = 0
    callback_l1_queue_overflow_total: int = 0
    callback_l2_queue_overflow_total: int = 0
    callback_l1_pending_gap_keys: int = 0
    callback_l2_pending_gap_keys: int = 0


class _SourceStageLatencyCounters:
    """Fixed-cardinality source timing counters with no event retention.

    These counters stay inside the QMT source process.  They deliberately do
    not add diagnostic timestamps to RawInput metadata or any public payload.
    """

    _STAGES = ("callback_enqueue", "queue_wait", "source_prepare")

    def __init__(self) -> None:
        self._values = {
            stage: {
                "samples_total": 0,
                "over_500us_total": 0,
                "over_1ms_total": 0,
                "over_2ms_total": 0,
                "max_ns": 0,
            }
            for stage in self._STAGES
        }

    def observe(self, stage: str, duration_ns: int) -> None:
        if stage not in self._values:
            raise ValueError("unsupported source latency stage")
        if duration_ns < 0:
            raise ValueError("duration_ns must be non-negative")
        values = self._values[stage]
        values["samples_total"] += 1
        values["over_500us_total"] += int(duration_ns > 500_000)
        values["over_1ms_total"] += int(duration_ns > 1_000_000)
        values["over_2ms_total"] += int(duration_ns > 2_000_000)
        values["max_ns"] = max(values["max_ns"], duration_ns)

    def snapshot(self) -> dict[str, int]:
        return {
            f"{stage}_latency_{name}": value
            for stage in self._STAGES
            for name, value in self._values[stage].items()
        }


def _required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RealQmtBindingError(f"{name} is required")
    return value


def _positive_int_env(name: str, default: int, maximum: int) -> int:
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError as error:
        raise RealQmtBindingError(f"{name} must be an integer") from error
    if value <= 0 or value > maximum:
        raise RealQmtBindingError(f"{name} is outside the approved bound")
    return value


def _activate_vendor_site_packages() -> None:
    """Expose the approved vendor install only at connect time."""
    raw_path = _required_env("DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES")
    path = Path(raw_path)
    if not path.is_absolute() or not path.is_dir():
        raise RealQmtBindingError(
            "DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES must be an existing absolute directory"
        )
    resolved = path.resolve()
    expected_fingerprint = os.environ.get(
        "DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256", ""
    ).strip().lower()
    if expected_fingerprint:
        python_abi = sysconfig.get_config_var("SOABI")
        if not isinstance(python_abi, str) or not python_abi:
            raise RealQmtBindingError("running Python does not expose an SDK ABI")
        try:
            actual_fingerprint = vendor_runtime_sha256(resolved, python_abi)
        except VendorRuntimeIdentityError as error:
            raise RealQmtBindingError("xtquant runtime identity cannot be verified") from error
        if actual_fingerprint != expected_fingerprint:
            raise RealQmtBindingError("xtquant runtime SHA-256 differs from approval")
    site.addsitedir(str(resolved))


def _installed_vendor_release() -> str:
    try:
        return importlib.metadata.version("xtquant")
    except importlib.metadata.PackageNotFoundError:
        package = importlib.import_module("xtquant")
        value = getattr(package, "__version__", None)
        if not isinstance(value, str) or not value.strip():
            raise RealQmtBindingError("directory-installed xtquant lacks a release identity")
        return value.strip()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_approved_plan(path: Path, expected_hash: str) -> _ApprovedPlan:
    if not path.is_file() or _sha256(path) != expected_hash:
        raise RealQmtBindingError("QMT subscription manifest SHA-256 does not match")
    document = load_subscription_parity_manifest(path)
    targets: list[_SubscriptionTarget] = []
    for entry in document["subscriptions"]:
        feed = _LANE_TO_FEED.get(str(entry["lane"]))
        if feed is None:
            raise RealQmtBindingError("QMT subscription manifest contains an unsupported lane")
        if entry.get("period") != _FEED_TO_PERIOD[feed]:
            raise RealQmtBindingError(
                "QMT subscription period does not match its approved lane"
            )
        depth = int(entry["options"]["depth"])
        for symbol in entry["symbols"]:
            targets.append(
                _SubscriptionTarget(
                    subscription_id=str(entry["subscription_id"]),
                    symbol=str(symbol),
                    feed=feed,
                    depth=depth,
                )
            )
    unique = {(target.symbol, target.feed) for target in targets}
    if not targets or len(unique) != len(targets):
        raise RealQmtBindingError("QMT subscription targets must be non-empty and unique")
    symbols = tuple(sorted({target.symbol for target in targets}))
    feeds = tuple(sorted({target.feed for target in targets}, key=lambda item: item.value))
    return _ApprovedPlan(
        manifest_hash=expected_hash,
        subscription=SdkSubscription(
            manifest_hash=expected_hash,
            symbols=symbols,
            feeds=feeds,
            depth=max(target.depth for target in targets),
        ),
        targets=tuple(targets),
    )


class XtQuantMarketDataClient(SourceSdkClient):
    """The only adapter that invokes the installed ``xtquant.xtdata`` package."""

    source_id = "qmt"

    def __init__(
        self,
        *,
        adapter: QmtCallbackAdapter,
        activation: QmtOwnerActivation,
        plan: _ApprovedPlan,
        queue_capacity: int,
        max_consecutive_overflow: int = 1_024,
        native_ingress: bool = False,
        stage_latency_metrics_enabled: bool = True,
    ) -> None:
        self._adapter = adapter
        self._native_ingress = native_ingress
        self._activation = activation
        self._plan = plan
        self._queue: queue.Queue[_FrozenVendorEvent] | NativeObjectRing[_FrozenVendorEvent]
        self._queue = (
            NativeObjectRing(queue_capacity)
            if native_ingress
            else queue.Queue(queue_capacity)
        )
        self._xtdata: object | None = None
        self._sdk_session_ref: str | None = None
        self._subscription_ids: list[int] = []
        self._active_target_count = 0
        self._feed_sequences: dict[tuple[FeedKind, str], itertools.count] = {}
        self._feed_locks: dict[tuple[FeedKind, str], threading.Lock] = {}
        self._source_sequence = itertools.count(1)
        self._native_sequence = itertools.count(1)
        self._native_period_sequences: dict[FeedKind, itertools.count] = {}
        self._native_symbol_sequences: dict[tuple[FeedKind, str], itertools.count] = {}
        self._worker_stop = threading.Event()
        self._worker: threading.Thread | None = None
        self._run_started = threading.Event()
        self._run_thread: threading.Thread | None = None
        self._run_failure: BaseException | None = None
        self._closing = False
        self._callback_gate = threading.Condition()
        self._callbacks_open = False
        self._callbacks_inflight = 0
        self._failure: BaseException | None = None
        self._callback_offered_total = 0
        self._callback_accepted_total = 0
        self._dropped_total = 0
        self._consecutive_overflow = 0
        self._max_consecutive_overflow = max_consecutive_overflow
        self._last_received_mono_ns = 0
        self._max_queue_delay_ns = 0
        self._stage_latency_metrics_enabled = stage_latency_metrics_enabled
        self._stage_latency = _SourceStageLatencyCounters()

    @property
    def dropped_total(self) -> int:
        return self._dropped_total

    def snapshot(self) -> QmtCallbackSnapshot:
        stage_latency = self._stage_latency.snapshot()
        if isinstance(self._queue, SplitCallbackQueue):
            l1_depth, l2_depth = self._queue.depths()
            l1_gaps, l2_gaps = self._queue.pending_gaps()
            lane_metrics = {
                'callback_split_lanes_enabled': 1,
                'callback_l1_queue_depth': l1_depth,
                'callback_l2_queue_depth': l2_depth,
                'callback_l1_queue_overflow_total': self._queue.l1_overflow,
                'callback_l2_queue_overflow_total': self._queue.l2_overflow,
                'callback_l1_pending_gap_keys': l1_gaps,
                'callback_l2_pending_gap_keys': l2_gaps,
            }
        else:
            lane_metrics = {}
        return QmtCallbackSnapshot(
            callback_offered_total=self._callback_offered_total,
            callback_accepted_total=self._callback_accepted_total,
            callback_overflow_total=self._dropped_total,
            callback_consecutive_overflow=self._consecutive_overflow,
            callback_queue_depth=self._queue.qsize(),
            callback_queue_capacity=self._queue.maxsize,
            callback_last_received_mono_ns=self._last_received_mono_ns,
            callback_max_queue_delay_ns=self._max_queue_delay_ns,
            **stage_latency,
            sdk_run_thread_alive=(
                self._run_thread is not None and self._run_thread.is_alive()
            ),
            sdk_run_failed=self._run_failure is not None,
            active_subscription_count=self._active_target_count,
            sdk_subscription_handle_count=len(self._subscription_ids),
            **lane_metrics,
        )

    def enable_split_callback_lanes(self, *, l1_capacity: int, l2_capacity: int) -> None:
        """Select the candidate before any SDK session or callback starts."""
        if (self._sdk_session_ref is not None or self._worker is not None or
                self._callback_offered_total or not self._queue.empty() or
                isinstance(self._queue, SplitCallbackQueue)):
            raise RealQmtBindingError('split callback lanes must be configured before source startup')
        candidate = SplitCallbackQueue(l1_capacity=l1_capacity, l2_capacity=l2_capacity,
                                       native=self._native_ingress,
                                       max_gap_keys=max(1, len(self._plan.targets)))
        old = self._queue
        self._queue = candidate
        if isinstance(old, NativeObjectRing):
            old.close()

    def connect(self, *, source_profile_ref: str) -> SdkSessionDescriptor:
        if source_profile_ref != self._activation.source_profile_ref:
            raise RealQmtBindingError("QMT source profile changed after owner approval")
        if _required_env("DATA_PLATFORM_QMT_PROVIDER_API") != _PROVIDER_API:
            raise RealQmtBindingError("QMT provider API contract is not approved")
        _activate_vendor_site_packages()
        installed_release = _installed_vendor_release()
        if installed_release != self._activation.source_sdk_release:
            raise RealQmtBindingError("installed xtquant release is not the approved release")
        if self._activation.source_field_schema_revision != QMT_CALLBACK_FIELD_REVISION:
            raise RealQmtBindingError("QMT callback field revision is not supported")
        xtdata = importlib.import_module("xtquant.xtdata")
        xtdata.enable_hello = False
        host = os.environ.get("DATA_PLATFORM_QMT_SDK_HOST", "").strip()
        port_text = os.environ.get("DATA_PLATFORM_QMT_SDK_PORT", "").strip()
        port = int(port_text) if port_text else None
        client = xtdata.connect(host, port)
        if client is None or not client.is_connected():
            raise RealQmtBindingError("xtquant did not establish a market-data connection")
        self._xtdata = xtdata
        self._sdk_session_ref = f"xtdata-{uuid.uuid4().hex}"
        self._failure = None
        self._run_failure = None
        self._closing = False
        self._run_started.clear()
        self._worker_stop.clear()
        with self._callback_gate:
            self._callbacks_open = True
            self._callbacks_inflight = 0
        self._worker = threading.Thread(
            target=self._publish_loop,
            name="qmt-real-callback-publisher",
            daemon=True,
        )
        self._worker.start()
        self._run_thread = threading.Thread(
            target=self._run_sdk_loop,
            name="qmt-real-sdk-run",
            daemon=True,
        )
        self._run_thread.start()
        if not self._run_started.wait(1.0):
            self._close_failed_connect(xtdata)
            raise RealQmtBindingError("xtquant run loop did not start")
        time.sleep(0)
        if self._run_failure is not None or not self._run_thread.is_alive():
            failure = self._run_failure
            self._close_failed_connect(xtdata)
            raise RealQmtBindingError("xtquant run loop exited during startup") from failure
        return SdkSessionDescriptor(
            sdk_session_ref=self._sdk_session_ref,
            sdk_release=installed_release,
            field_schema_revision=QMT_CALLBACK_FIELD_REVISION,
        )

    def subscribe(
        self, session: SdkSessionDescriptor, subscription: SdkSubscription
    ) -> None:
        self._require_session(session)
        if subscription != self._plan.subscription:
            raise RealQmtBindingError("QMT subscription differs from the approved manifest")
        xtdata = self._require_xtdata()
        installed: list[int] = []
        retry_attempts = _positive_int_env(
            "DATA_PLATFORM_QMT_SUBSCRIBE_RETRY_ATTEMPTS", 3, 10
        )
        retry_delay_ms = _positive_int_env(
            "DATA_PLATFORM_QMT_SUBSCRIBE_RETRY_DELAY_MS", 1_000, 10_000
        )
        whole_quote_timeout = _positive_int_env(
            "DATA_PLATFORM_QMT_WHOLE_QUOTE_TIMEOUT_SECONDS", 30, 180
        )
        l1_targets = tuple(
            target for target in self._plan.targets if target.feed is FeedKind.L1_TICK
        )
        quote_targets = tuple(
            target for target in self._plan.targets if target.feed is not FeedKind.L1_TICK
        )

        def subscribe_with_retry(
            *, progress_index: int, operation: Callable[[], object], mode: str
        ) -> int:
            for attempt in range(1, retry_attempts + 1):
                try:
                    subscription_id = operation()
                    if not isinstance(subscription_id, int) or isinstance(
                        subscription_id, bool
                    ) or subscription_id <= 0:
                        raise RealQmtBindingError(
                            "xtquant rejected an approved subscription"
                        )
                    return subscription_id
                except Exception as error:
                    if attempt >= retry_attempts:
                        raise RealQmtBindingError(
                            "xtquant subscription retries exhausted at "
                            f"target {progress_index}/{len(self._plan.targets)} "
                            f"mode={mode}"
                        ) from error
                    print(
                        "QMT_SUBSCRIPTION_RETRY="
                        f"{progress_index}/{len(self._plan.targets)} "
                        f"attempt={attempt + 1}/{retry_attempts} mode={mode}",
                        flush=True,
                    )
                    time.sleep(retry_delay_ms / 1_000)
            raise AssertionError("subscription retry loop did not return")

        try:
            if l1_targets:
                l1_callback = self._callback_for_targets(l1_targets)
                l1_symbols = [target.symbol for target in l1_targets]
                installed.append(
                    subscribe_with_retry(
                        progress_index=len(l1_targets),
                        mode="whole_quote",
                        operation=lambda: xtdata.subscribe_whole_quote(
                            l1_symbols,
                            callback=l1_callback,
                            timeout_second=whole_quote_timeout,
                        ),
                    )
                )
                print(
                    "QMT_SUBSCRIPTION_PROGRESS="
                    f"{len(l1_targets)}/{len(self._plan.targets)} "
                    "mode=whole_quote",
                    flush=True,
                )
            for index, target in enumerate(
                quote_targets, start=len(l1_targets) + 1
            ):
                callback = self._callback_for(target)
                installed.append(
                    subscribe_with_retry(
                        progress_index=index,
                        mode="subscribe_quote",
                        operation=lambda target=target, callback=callback: xtdata.subscribe_quote(
                            target.symbol,
                            period=_FEED_TO_PERIOD[target.feed],
                            start_time="",
                            end_time="",
                            count=0,
                            callback=callback,
                        ),
                    )
                )
                print(
                    f"QMT_SUBSCRIPTION_PROGRESS={index}/{len(self._plan.targets)}",
                    flush=True,
                )
        except BaseException:
            for subscription_id in reversed(installed):
                xtdata.unsubscribe_quote(subscription_id)
            raise
        self._subscription_ids = installed
        self._active_target_count = len(self._plan.targets)

    def unsubscribe(
        self, session: SdkSessionDescriptor, subscription: SdkSubscription
    ) -> None:
        self._require_session(session)
        if subscription != self._plan.subscription:
            raise RealQmtBindingError("QMT unsubscribe differs from the approved manifest")
        xtdata = self._require_xtdata()
        failures: list[BaseException] = []
        for subscription_id in reversed(self._subscription_ids):
            try:
                result = xtdata.unsubscribe_quote(subscription_id)
                if result is False:
                    raise RealQmtBindingError("xtquant rejected unsubscribe")
            except BaseException as error:
                failures.append(error)
        self._subscription_ids = []
        self._active_target_count = 0
        if failures:
            raise RealQmtBindingError("one or more xtquant subscriptions could not stop") from failures[0]

    def close(self, session: SdkSessionDescriptor) -> None:
        self._require_session(session)
        xtdata = self._require_xtdata()
        self._closing = True
        gate_failure: RealQmtBindingError | None = None
        deadline = time.monotonic() + 5.0
        with self._callback_gate:
            self._callbacks_open = False
            while self._callbacks_inflight and time.monotonic() < deadline:
                self._callback_gate.wait(deadline - time.monotonic())
            if self._callbacks_inflight:
                gate_failure = RealQmtBindingError("QMT callbacks did not drain")
        run_failure: RealQmtBindingError | None = None
        try:
            xtdata.disconnect()
        finally:
            run_thread = self._run_thread
            if run_thread is not None:
                run_thread.join(timeout=5)
                if run_thread.is_alive():
                    run_failure = RealQmtBindingError("xtquant run loop did not stop")
            self._worker_stop.set()
            worker = self._worker
            worker_failure: RealQmtBindingError | None = None
            if worker is not None:
                worker.join(timeout=5)
                if worker.is_alive():
                    worker_failure = RealQmtBindingError(
                        "QMT callback publisher did not stop"
                    )
            if isinstance(self._queue, (NativeObjectRing, SplitCallbackQueue)):
                self._queue.close()
            self._worker = None
            self._run_thread = None
            self._xtdata = None
            self._sdk_session_ref = None
            self._subscription_ids = []
            self._active_target_count = 0
        for failure in (gate_failure, run_failure, worker_failure):
            if failure is not None:
                raise failure

    def raise_if_failed(self) -> None:
        if self._failure is not None:
            raise RealQmtBindingError("QMT callback publication failed") from self._failure
        if self._run_failure is not None:
            raise RealQmtBindingError("xtquant run loop failed") from self._run_failure
        if (
            not self._closing
            and self._sdk_session_ref is not None
            and (self._run_thread is None or not self._run_thread.is_alive())
        ):
            raise RealQmtBindingError("xtquant run loop is not alive")

    def _callback_for(self, target: _SubscriptionTarget):
        return self._callback_for_targets((target,))

    def _callback_for_targets(self, targets: tuple[_SubscriptionTarget, ...]):
        from realtime.runtime.private_source_timing import enabled as private_timing_enabled
        if not targets:
            raise RealQmtBindingError("xtquant callback target set is empty")
        targets_by_symbol = {target.symbol: target for target in targets}
        if len(targets_by_symbol) != len(targets):
            raise RealQmtBindingError("xtquant callback targets contain duplicate symbols")
        for target in targets:
            self._feed_sequences[(target.feed, target.symbol)] = itertools.count(1)
            self._feed_locks[(target.feed, target.symbol)] = threading.Lock()

        def callback(batch: object) -> None:
            with self._callback_gate:
                if not self._callbacks_open:
                    return
                self._callbacks_inflight += 1
            try:
                received_at_utc_ns = time.time_ns()
                received_at_mono_ns = time.monotonic_ns()
                native_callback_seq = next(self._native_sequence)
                feed = targets[0].feed
                period_callback_seq = next(self._native_period_sequences.setdefault(feed, itertools.count(1)))
                if not isinstance(batch, Mapping):
                    raise RealQmtBindingError("xtquant callback batch is not a mapping")
                if any(not isinstance(symbol, str) for symbol in batch):
                    raise RealQmtBindingError(
                        "xtquant callback contains a non-string symbol"
                    )
                unexpected = set(batch) - set(targets_by_symbol)
                if unexpected:
                    raise RealQmtBindingError(
                        "xtquant callback contains an unsubscribed symbol"
                    )
                for symbol_index, symbol in enumerate(batch):
                    target = targets_by_symbol[symbol]
                    key = (target.feed, target.symbol)
                    serial = self._feed_locks[key] if isinstance(self._queue, SplitCallbackQueue) else nullcontext()
                    with serial:
                        records = _records_for_symbol(batch, target.symbol)
                        symbol_period_seq = next(self._native_symbol_sequences.setdefault(key, itertools.count(1)))
                        for record_index, record in enumerate(records):
                            feed_sequence = next(self._feed_sequences[key])
                            self._callback_offered_total += 1
                            self._last_received_mono_ns = received_at_mono_ns
                            frozen_record = _freeze_callback_record(record)
                            enqueued_at_mono_ns = (
                                time.monotonic_ns()
                                if self._stage_latency_metrics_enabled or private_timing_enabled()
                                else 0
                            )
                            try:
                                self._queue.put_nowait(
                                    _FrozenVendorEvent(
                                        target=target,
                                        feed_sequence=feed_sequence,
                                        received_at_utc_ns=received_at_utc_ns,
                                        received_at_mono_ns=received_at_mono_ns,
                                        vendor_record=frozen_record,
                                        enqueued_at_mono_ns=enqueued_at_mono_ns,
                                        native_callback_seq=native_callback_seq,
                                        period_callback_seq=period_callback_seq,
                                        symbol_period_seq=symbol_period_seq,
                                        native_batch_record_index=record_index,
                                        native_batch_record_count=len(records),
                                        native_callback_symbol_index=symbol_index,
                                        native_callback_symbol_count=len(batch),
                                    )
                                )
                            except queue.Full:
                                self._dropped_total += 1
                                self._consecutive_overflow += 1
                                if (
                                    not isinstance(self._queue, SplitCallbackQueue)
                                    and self._consecutive_overflow >= self._max_consecutive_overflow
                                ):
                                    self._failure = RealQmtBindingError(
                                        "QMT callback queue remained full"
                                    )
                                    self._worker_stop.set()
                            else:
                                self._callback_accepted_total += 1
                                self._consecutive_overflow = 0
                                if self._stage_latency_metrics_enabled:
                                    self._stage_latency.observe(
                                        "callback_enqueue",
                                        enqueued_at_mono_ns - received_at_mono_ns,
                                    )
            except BaseException as error:
                self._failure = error
                self._worker_stop.set()
            finally:
                with self._callback_gate:
                    self._callbacks_inflight -= 1
                    if self._callbacks_inflight == 0:
                        self._callback_gate.notify_all()

        return callback

    def _publish_loop(self) -> None:
        from realtime.runtime.private_source_timing import set_context,clear_context
        try:
            while not self._worker_stop.is_set() or not self._queue.empty():
                try:
                    event = self._queue.get(timeout=0.05)
                except queue.Empty:
                    continue
                gap_published = False
                try:
                    if isinstance(event, CallbackGap):
                        self._adapter.emit_source_gap(
                            source_session_id=self._activation.source_session_id,
                            source_sequence=next(self._source_sequence),
                            feed_kind=event.target.feed, symbol=event.target.symbol,
                            sequence_start=event.sequence_start, sequence_end=event.sequence_end,
                            detected_at_utc_ns=event.detected_at_utc_ns,
                        )
                        gap_published = True
                        continue
                    dequeued_at_mono_ns = time.monotonic_ns()
                    queue_delay_ns = max(
                        0, dequeued_at_mono_ns - event.received_at_mono_ns
                    )
                    self._max_queue_delay_ns = max(
                        self._max_queue_delay_ns, queue_delay_ns
                    )
                    if self._stage_latency_metrics_enabled:
                        self._stage_latency.observe(
                            "queue_wait",
                            max(0, dequeued_at_mono_ns - event.enqueued_at_mono_ns),
                        )
                    source_sequence = next(self._source_sequence)
                    set_context(source_sequence,event.received_at_mono_ns,
                        event.enqueued_at_mono_ns,dequeued_at_mono_ns)
                    payload = _canonical_payload(event)
                    if self._stage_latency_metrics_enabled:
                        self._stage_latency.observe(
                            "source_prepare",
                            time.monotonic_ns() - dequeued_at_mono_ns,
                        )
                    self._adapter.emit_source_callback(
                        ProviderCallback(
                            source_session_id=self._activation.source_session_id,
                            source_sequence=source_sequence,
                            feed_sequence=event.feed_sequence,
                            feed_kind=event.target.feed,
                            symbol=event.target.symbol,
                            exchange=_exchange(event.target.symbol),
                            received_at_utc_ns=event.received_at_utc_ns,
                            payload_encoding=QMT_CALLBACK_ENCODING,
                            raw_payload=payload,
                            source_callback_type=(
                                (
                                    "xtdata.subscribe_whole_quote:"
                                    if event.target.feed is FeedKind.L1_TICK
                                    else "xtdata.subscribe_quote:"
                                )
                                + _FEED_TO_PERIOD[event.target.feed]
                            ),
                            metadata={
                                "native_callback_seq": event.native_callback_seq,
                                "period_callback_seq": event.period_callback_seq,
                                "symbol_period_seq": event.symbol_period_seq,
                                "native_batch_record_index": event.native_batch_record_index,
                                "native_batch_record_count": event.native_batch_record_count,
                                "native_callback_symbol_index": event.native_callback_symbol_index,
                                "native_callback_symbol_count": event.native_callback_symbol_count,
                                "received_at_mono_ns": event.received_at_mono_ns,
                                "subscription_id": event.target.subscription_id,
                                "subscription_config_hash": self._plan.manifest_hash,
                                "market_key": event.target.symbol.rsplit(".", 1)[-1],
                                "trade_date": time.strftime("%Y-%m-%d"),
                            },
                        )
                    )
                finally:
                    clear_context()
                    if isinstance(event, CallbackGap) and not gap_published:
                        self._queue.task_done(requeue_gap=True)
                    else:
                        self._queue.task_done()
        except BaseException as error:
            self._failure = error
            self._worker_stop.set()

    def _run_sdk_loop(self) -> None:
        xtdata = self._require_xtdata()
        self._run_started.set()
        try:
            xtdata.run()
        except BaseException as error:
            self._run_failure = error
        else:
            if not self._closing:
                self._run_failure = RealQmtBindingError(
                    "xtquant run loop returned unexpectedly"
                )

    def _close_failed_connect(self, xtdata: object) -> None:
        self._closing = True
        with self._callback_gate:
            self._callbacks_open = False
        try:
            xtdata.disconnect()
        finally:
            self._worker_stop.set()
            if self._run_thread is not None:
                self._run_thread.join(timeout=1)
            if self._worker is not None:
                self._worker.join(timeout=1)
            self._run_thread = None
            self._worker = None
            self._xtdata = None
            self._sdk_session_ref = None

    def _require_session(self, session: SdkSessionDescriptor) -> None:
        if self._sdk_session_ref is None or session.sdk_session_ref != self._sdk_session_ref:
            raise RealQmtBindingError("QMT SDK session is not active")

    def _require_xtdata(self):
        if self._xtdata is None:
            raise RealQmtBindingError("xtquant market-data client is not connected")
        return self._xtdata


@dataclass
class RealQmtBinding:
    owner: QmtSdkOwner
    client: XtQuantMarketDataClient
    activation: QmtOwnerActivation
    subscription: SdkSubscription
    ready_callback: Callable[[], None] | None = None

    def snapshot(self) -> QmtCallbackSnapshot:
        return self.client.snapshot()

    def set_ready_callback(self, callback: Callable[[], None]) -> None:
        self.ready_callback = callback

    def run(self, *, stop_event: threading.Event) -> None:
        self.owner.start(activation=self.activation, subscription=self.subscription)
        if self.ready_callback is not None:
            self.ready_callback()
        try:
            while not stop_event.wait(0.25):
                self.client.raise_if_failed()
        finally:
            if self.owner.active:
                self.owner.stop()


def _callback_lane_settings() -> tuple[int, int] | None:
    mode = os.environ.get('DATA_PLATFORM_QMT_CALLBACK_LANE_MODE', 'single').strip()
    if mode == 'single':
        return None
    if mode != 'split':
        raise RealQmtBindingError('unsupported callback lane mode')
    l1 = _positive_int_env('DATA_PLATFORM_QMT_CALLBACK_L1_QUEUE_CAPACITY', 65_536, 1_000_000)
    l2 = _positive_int_env('DATA_PLATFORM_QMT_CALLBACK_L2_QUEUE_CAPACITY', 65_536, 1_000_000)
    if l1 & (l1 - 1) or l2 & (l2 - 1):
        raise RealQmtBindingError('native callback lane capacities must be powers of two')
    return l1, l2


def create_binding(
    output: object,
    *,
    activation: QmtOwnerActivation,
    publication_gate: PublicationGate,
) -> RealQmtBinding:
    manifest_path = Path(_required_env("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH"))
    manifest_hash = _required_env("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256").lower()
    plan = _load_approved_plan(manifest_path, manifest_hash)
    adapter = QmtCallbackAdapter(
        bridge=output,
        publication_gate=publication_gate,
        initial_feed_sequence=1,
    )
    client = XtQuantMarketDataClient(
        adapter=adapter,
        activation=activation,
        plan=plan,
        queue_capacity=_positive_int_env(
            "DATA_PLATFORM_QMT_CALLBACK_QUEUE_CAPACITY", 65_536, 1_000_000
        ),
        max_consecutive_overflow=_positive_int_env(
            "DATA_PLATFORM_QMT_MAX_CONSECUTIVE_OVERFLOW", 1_024, 1_000_000
        ),
        native_ingress=True,
    )
    lanes = _callback_lane_settings()
    if lanes is not None:
        client.enable_split_callback_lanes(l1_capacity=lanes[0], l2_capacity=lanes[1])
    return RealQmtBinding(
        owner=QmtSdkOwner(client=client, adapter=adapter),
        client=client,
        activation=activation,
        subscription=plan.subscription,
    )


def _records_for_symbol(batch: object, symbol: str) -> tuple[object, ...]:
    if not isinstance(batch, Mapping) or symbol not in batch:
        raise RealQmtBindingError("xtquant callback does not contain the subscribed symbol")
    value = batch[symbol]
    if isinstance(value, list):
        return tuple(value)
    return (value,)


def _freeze_callback_record(record: object) -> Mapping[str, object]:
    """Take one bounded, shallow SDK record snapshot without serialization."""
    if not isinstance(record, Mapping) or len(record) > 256:
        raise RealQmtBindingError("xtquant callback record is not a bounded mapping")
    frozen: dict[str, object] = {}
    for key, value in record.items():
        if not isinstance(key, str):
            raise RealQmtBindingError("xtquant callback record key is not text")
        if isinstance(value, (list, tuple)):
            if len(value) > 8_192:
                raise RealQmtBindingError("xtquant callback sequence exceeds its bound")
            frozen[key] = tuple(value)
        elif isinstance(value, Mapping):
            if len(value) > 256:
                raise RealQmtBindingError("xtquant callback nested mapping exceeds its bound")
            frozen[key] = dict(value)
        elif isinstance(value, bytes):
            frozen[key] = bytes(value)
        else:
            frozen[key] = value
    return frozen


def _json_safe(value: object) -> object:
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        return {"__qmt_non_finite__": repr(value)}
    if isinstance(value, bytes):
        return {"__qmt_bytes_base64__": base64.b64encode(value).decode("ascii")}
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    item = getattr(value, "item", None)
    if callable(item):
        return _json_safe(item())
    tolist = getattr(value, "tolist", None)
    if callable(tolist):
        return _json_safe(tolist())
    raise RealQmtBindingError(f"unsupported xtquant callback value: {type(value).__name__}")


def _canonical_payload(event: _FrozenVendorEvent) -> bytes:
    vendor = _json_safe(event.vendor_record)
    if not isinstance(vendor, Mapping):
        raise RealQmtBindingError("frozen xtquant record is not a mapping")
    document: dict[str, object] = {
        "feed_kind": event.target.feed.value,
        "event_time_ns": _event_time_ns(vendor),
        "vendor_payload": vendor,
    }
    if event.target.feed is FeedKind.L2_QUOTE:
        document.update(
            operation="snapshot",
            bids=_price_levels(vendor, "bidPrice", "bidVol", event.target.depth),
            asks=_price_levels(vendor, "askPrice", "askVol", event.target.depth),
        )
    elif event.target.feed is FeedKind.L2_TRANSACTION:
        document.update(
            price=vendor.get("price"),
            quantity=vendor.get("volume"),
            amount=vendor.get("amount"),
        )
    else:
        # Tick volume is cumulative and L2 order volume is an individual order,
        # not an aggregated price level.  Preserve both feeds as raw facts without
        # inventing a derived trade or book mutation.
        document["derived_policy"] = "raw_only"
    return json.dumps(
        document,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _event_time_ns(vendor: Mapping[str, object]) -> int | None:
    value = vendor.get("time")
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        return None
    return value if value >= 10**17 else value * 1_000_000


def _price_levels(
    vendor: Mapping[str, object], price_key: str, volume_key: str, depth: int
) -> list[dict[str, float]] | None:
    prices = vendor.get(price_key, [])
    volumes = vendor.get(volume_key, [])
    if not isinstance(prices, (list, tuple)) or not isinstance(volumes, (list, tuple)):
        return None
    levels: list[dict[str, float]] = []
    for price, volume in itertools.islice(zip(prices, volumes), depth):
        if (
            isinstance(price, (int, float))
            and not isinstance(price, bool)
            and math.isfinite(float(price))
            and float(price) > 0
            and isinstance(volume, (int, float))
            and not isinstance(volume, bool)
            and math.isfinite(float(volume))
            and float(volume) >= 0
        ):
            levels.append({"price": float(price), "quantity": float(volume)})
    return levels


def _exchange(symbol: str) -> str:
    suffix = symbol.rsplit(".", 1)[-1].upper()
    return {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}.get(suffix, suffix)


__all__ = [
    "QmtCallbackSnapshot",
    "RealQmtBinding",
    "RealQmtBindingError",
    "create_binding",
]
