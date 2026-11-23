from __future__ import annotations

import pytest

from scripts.verify.verify_linux_l2_live_readiness import (
    LinuxL2LiveReadinessError,
    evaluate,
    evaluate_sdk_ready,
)


COMMIT = "a" * 40


def _metrics(
    *, p99: int = 4_000_000, overflow: int = 0, wal_free_bytes: int = 20 * 1024**3
) -> str:
    lines: list[str] = []

    def add(name: str, role: str, replica: str, value: int) -> None:
        lines.append(f'{name}{{role="{role}",replica="{replica}"}} {value}')

    replicas = {
        "qmt-source": ("owner",),
        "raw-worker": ("r0",),
        "l2-worker": ("blue-s0-r0", "blue-s0-r1"),
        "bar-worker": ("blue-s0-r0", "blue-s0-r1"),
        "checkpoint-worker": ("r0",),
        "ws-gateway": ("blue-r0", "blue-r1"),
    }
    for role, names in replicas.items():
        for replica in names:
            add("data_platform_realtime_role_up", role, replica, 1)
    add("data_platform_realtime_callback_accepted_total", "qmt-source", "owner", 100)
    add("data_platform_realtime_active_subscription_count", "qmt-source", "owner", 46)
    add("data_platform_realtime_sdk_subscription_handle_count", "qmt-source", "owner", 31)
    add("data_platform_realtime_callback_overflow_total", "qmt-source", "owner", overflow)
    add("data_platform_realtime_would_block_total", "qmt-source", "owner", 0)
    add("data_platform_realtime_persisted_total", "raw-worker", "r0", 100)
    add("data_platform_realtime_wal_disk_free_bytes", "raw-worker", "r0", wal_free_bytes)
    add("data_platform_realtime_wal_disk_free_inodes", "raw-worker", "r0", 200_000)
    for replica in replicas["l2-worker"]:
        add("data_platform_realtime_consumed_total", "l2-worker", replica, 100)
        add(
            "data_platform_realtime_internal_fit_total_latency_p99_ns",
            "l2-worker",
            replica,
            p99,
        )
        add("data_platform_realtime_output_would_block_total", "l2-worker", replica, 0)
    for replica in replicas["bar-worker"]:
        add("data_platform_realtime_consumed_total", "bar-worker", replica, 100)
        add("data_platform_realtime_output_would_block_total", "bar-worker", replica, 0)
    add("data_platform_realtime_consumed_total", "checkpoint-worker", "r0", 100)
    for replica in replicas["ws-gateway"]:
        add("data_platform_realtime_consumed_total", "ws-gateway", replica, 100)
    return "\n".join(lines) + "\n"


def _health() -> tuple[dict[str, object], ...]:
    return (
        {"status": "ready", "release_commit": COMMIT},
        {"status": "ready", "release_commit": COMMIT},
    )


def test_real_live_readiness_requires_dual_fit_and_zero_hot_path_loss() -> None:
    result = evaluate(
        _metrics(),
        _health(),
        expected_commit=COMMIT,
        minimum_callbacks=100,
        maximum_p99_ns=10_000_000,
    )
    assert result["callback_accepted_total"] == 100
    assert result["l2_internal_fit_p99_ns"] == 4_000_000


@pytest.mark.parametrize(
    "metrics",
    (
        _metrics(p99=11_000_000),
        _metrics(overflow=1),
        _metrics(wal_free_bytes=1024),
    ),
)
def test_real_live_readiness_fails_closed_on_latency_or_loss(metrics: str) -> None:
    with pytest.raises(LinuxL2LiveReadinessError):
        evaluate(
            metrics,
            _health(),
            expected_commit=COMMIT,
            minimum_callbacks=100,
            maximum_p99_ns=10_000_000,
        )


def test_market_closed_sdk_readiness_requires_every_real_subscription() -> None:
    result = evaluate_sdk_ready(
        _metrics(),
        _health(),
        expected_commit=COMMIT,
        expected_subscriptions=46,
        expected_sdk_handles=31,
    )
    assert result["active_subscription_count"] == 46
    assert result["sdk_subscription_handle_count"] == 31
    assert result["callback_accepted_total"] == 100


def test_market_closed_sdk_readiness_rejects_partial_subscriptions() -> None:
    with pytest.raises(LinuxL2LiveReadinessError, match="subscription count"):
        evaluate_sdk_ready(
            _metrics().replace(
                'data_platform_realtime_active_subscription_count{role="qmt-source",replica="owner"} 46',
                'data_platform_realtime_active_subscription_count{role="qmt-source",replica="owner"} 45',
            ),
            _health(),
            expected_commit=COMMIT,
            expected_subscriptions=46,
            expected_sdk_handles=31,
        )


def test_market_closed_sdk_readiness_rejects_wrong_handle_strategy() -> None:
    with pytest.raises(LinuxL2LiveReadinessError, match="handle count"):
        evaluate_sdk_ready(
            _metrics().replace(
                'data_platform_realtime_sdk_subscription_handle_count{role="qmt-source",replica="owner"} 31',
                'data_platform_realtime_sdk_subscription_handle_count{role="qmt-source",replica="owner"} 30',
            ),
            _health(),
            expected_commit=COMMIT,
            expected_subscriptions=46,
            expected_sdk_handles=31,
        )
