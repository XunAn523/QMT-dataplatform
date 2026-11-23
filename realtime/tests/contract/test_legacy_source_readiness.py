from realtime.legacy_compat.full_app import _source_metrics_ready


def _metrics(up: int = 1, age: float = 1) -> str:
    identity = '{role="qmt-source",replica="owner"}'
    return "\n".join(
        f"data_platform_realtime_{name}{identity} {value}"
        for name, value in (
            ("role_up", up),
            ("telemetry_age_seconds", age),
            ("active_subscription_count", 46),
            ("sdk_subscription_handle_count", 31),
        )
    )


def test_live_source_requires_fresh_telemetry_and_real_handles() -> None:
    assert _source_metrics_ready(_metrics())
    assert not _source_metrics_ready(_metrics(up=0))
    assert not _source_metrics_ready(_metrics(age=16))
    assert not _source_metrics_ready(_metrics().replace("handle_count" + '{role="qmt-source",replica="owner"} 31', "handle_count" + '{role="qmt-source",replica="owner"} 0'))
    assert not _source_metrics_ready(_metrics().replace("data_platform_realtime_role_up", "unrelated_role_up"))
