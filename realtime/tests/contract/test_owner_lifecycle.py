from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.lifecycle import (  # noqa: E402
    LANES,
    LifecycleViolation,
    OwnerLifecycle,
    OwnerLifecycleState,
    RetryPolicy,
    SubscriptionSpec,
)
from realtime.poller_owner.owner_guard import (  # noqa: E402
    OwnerGuardResult,
    OwnerGuardState,
)
from realtime.poller_owner.raw_callback_port import RecordingRawCallbackPort  # noqa: E402
from realtime.poller_owner.replay_callback_adapter import ReplayCallbackAdapter  # noqa: E402
from realtime.runtime.systemd.notify_port import RecordingSdNotifyPort  # noqa: E402
from scripts.replay.build_raw_replay_manifest import (  # noqa: E402
    build_manifest_document,
    write_immutable_manifest,
)


FIXTURE_ROOT = REPOSITORY_ROOT / "realtime" / "tests" / "fixtures" / "replay" / "sealed"
PARITY_PATH = FIXTURE_ROOT / "subscription_parity_manifest.json"
INPUT_SPECS = {
    "l1tick": "l1tick.jsonl",
    "l2quote": "l2quote.jsonl",
    "l2order": "l2order.jsonl",
    "l2transaction": "l2transaction.jsonl",
}


def ready_guard() -> OwnerGuardResult:
    return OwnerGuardResult(
        state=OwnerGuardState.READY,
        start_permitted=True,
        process_should_exit=False,
        findings=(),
    )


def blocked_guard() -> OwnerGuardResult:
    return OwnerGuardResult(
        state=OwnerGuardState.BLOCKED_SINGLETON_CONFLICT,
        start_permitted=False,
        process_should_exit=False,
        findings=("owner_lock_present",),
    )


def subscriptions() -> tuple[SubscriptionSpec, ...]:
    return tuple(SubscriptionSpec(lane, f"{lane}-primary") for lane in LANES)


def build_owner(*, notifier: RecordingSdNotifyPort | None = None) -> OwnerLifecycle:
    return OwnerLifecycle(
        main_pid=4242,
        subscriptions=subscriptions(),
        retry_policy=RetryPolicy(
            minimum_delay_ns=100,
            maximum_delay_ns=1_000,
            maximum_attempts=2,
            jitter_ratio=0,
        ),
        initial_generation=6,
        notifier=notifier,
    )


def make_streaming(owner: OwnerLifecycle) -> int:
    owner.start(ready_guard())
    generation = owner.snapshot().active_generation
    assert generation is not None
    owner.connection_succeeded(generation)
    for lane in LANES:
        owner.subscription_succeeded(generation, lane)
    return generation


class OwnerLifecycleTest(unittest.TestCase):
    def test_owner_guard_conflict_blocks_but_never_requests_process_exit(self) -> None:
        owner = build_owner()
        owner.start(blocked_guard())
        snapshot = owner.snapshot()
        self.assertEqual(OwnerLifecycleState.BLOCKED_SINGLETON_CONFLICT, snapshot.state)
        self.assertEqual(4242, snapshot.main_pid)
        self.assertIsNone(snapshot.active_generation)
        self.assertEqual((), snapshot.subscription_ledger)

    def test_subscription_failure_releases_generation_and_reconnects_with_new_generation(self) -> None:
        owner = build_owner()
        owner.start(ready_guard())
        first_generation = owner.snapshot().active_generation
        assert first_generation is not None
        owner.connection_succeeded(first_generation)
        owner.subscription_succeeded(first_generation, "l1tick")
        owner.subscription_failed(
            first_generation,
            "l2quote",
            now_mono_ns=10,
            reason="subscription_failure",
        )
        degraded = owner.snapshot()
        self.assertEqual(OwnerLifecycleState.DEGRADED, degraded.state)
        self.assertIsNone(degraded.active_generation)
        self.assertEqual((), degraded.subscription_ledger)
        self.assertEqual(1, degraded.retry_attempts)
        assert degraded.retry_schedule is not None
        self.assertEqual(110, degraded.retry_schedule.retry_at_mono_ns)
        self.assertFalse(owner.advance(now_mono_ns=109))
        self.assertTrue(owner.advance(now_mono_ns=110))
        reconnected = owner.snapshot()
        self.assertEqual(OwnerLifecycleState.QMT_CONNECTING, reconnected.state)
        self.assertEqual(first_generation + 1, reconnected.active_generation)
        with self.assertRaisesRegex(LifecycleViolation, "stale or unknown generation"):
            owner.connection_succeeded(first_generation)
        self.assertEqual(4242, owner.snapshot().main_pid)

    def test_lane_stall_rebuilds_all_subscriptions_then_reaches_streaming_again(self) -> None:
        owner = build_owner()
        first_generation = make_streaming(owner)
        owner.lane_stalled(
            first_generation,
            "l2transaction",
            now_mono_ns=20,
            reason="lane_stalled",
        )
        self.assertEqual(OwnerLifecycleState.DEGRADED, owner.snapshot().state)
        self.assertTrue(owner.advance(now_mono_ns=120))
        second_generation = owner.snapshot().active_generation
        assert second_generation is not None
        owner.connection_succeeded(second_generation)
        for lane in LANES:
            owner.subscription_succeeded(second_generation, lane)
        snapshot = owner.snapshot()
        self.assertEqual(OwnerLifecycleState.STREAMING, snapshot.state)
        self.assertEqual(first_generation + 1, snapshot.active_generation)
        self.assertEqual(0, snapshot.retry_attempts)
        self.assertTrue(all(entry.generation == second_generation for entry in snapshot.subscription_ledger))

    def test_retry_is_finite_and_never_transitions_to_stopping(self) -> None:
        owner = build_owner()
        owner.start(ready_guard())
        for now in (0, 100, 300):
            generation = owner.snapshot().active_generation
            assert generation is not None
            owner.connection_failed(generation, now_mono_ns=now, reason="connect_failure")
            schedule = owner.snapshot().retry_schedule
            if schedule is not None:
                self.assertTrue(owner.advance(now_mono_ns=schedule.retry_at_mono_ns))
        snapshot = owner.snapshot()
        self.assertEqual(OwnerLifecycleState.DEGRADED, snapshot.state)
        self.assertIsNone(snapshot.retry_schedule)
        self.assertEqual(3, snapshot.retry_attempts)
        self.assertNotIn(OwnerLifecycleState.STOPPING, owner.transition_log)
        self.assertEqual(4242, snapshot.main_pid)

    def test_replay_uses_streaming_port_and_generation_without_background_work(self) -> None:
        owner = build_owner()
        generation = make_streaming(owner)
        self.assertEqual(7, generation)
        with tempfile.TemporaryDirectory(prefix="data-platform-step05-") as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.json"
            document = build_manifest_document(
                input_root=FIXTURE_ROOT,
                subscription_parity_manifest_path=PARITY_PATH,
                trade_date="2026-08-21",
                manifest_id="step05-replay-fixture",
                created_at_utc="2026-08-21T00:00:00Z",
                input_specs=INPUT_SPECS,
            )
            write_immutable_manifest(document, manifest_path, FIXTURE_ROOT)
            adapter = ReplayCallbackAdapter(
                replay_manifest_path=manifest_path,
                subscription_parity_manifest_path=PARITY_PATH,
                input_root=FIXTURE_ROOT,
            )
            port = RecordingRawCallbackPort()
            for batch in adapter.batches:
                owner.deliver_replay_batch(batch, port)
        self.assertEqual((10, 20, 30, 40), tuple(batch.callback_seq for batch in port.accepted_batches))
        self.assertEqual(4, owner.snapshot().replay_batches_delivered)

    def test_notifier_reports_readiness_and_keeps_watchdog_alive_while_degraded(self) -> None:
        notifier = RecordingSdNotifyPort()
        owner = build_owner(notifier=notifier)
        generation = make_streaming(owner)
        self.assertIn("READY=1", notifier.messages)
        self.assertTrue(owner.watchdog_tick())
        owner.lane_stalled(generation, "l1tick", now_mono_ns=0, reason="lane_stalled")
        self.assertTrue(owner.watchdog_tick())
        self.assertEqual(2, notifier.messages.count("WATCHDOG=1"))
        self.assertEqual(1, notifier.messages.count("READY=1"))
        owner.request_controlled_stop()
        self.assertFalse(owner.watchdog_tick())
        self.assertEqual(OwnerLifecycleState.STOPPING, owner.snapshot().state)

    def test_rejects_invalid_subscription_set_and_retry_policy(self) -> None:
        with self.assertRaisesRegex(LifecycleViolation, "exactly one entry"):
            OwnerLifecycle(
                main_pid=1,
                subscriptions=subscriptions()[:-1],
                retry_policy=RetryPolicy(1, 1, 1),
            )
        with self.assertRaisesRegex(LifecycleViolation, "maximum_delay_ns"):
            RetryPolicy(2, 1, 1)


if __name__ == "__main__":
    unittest.main()
