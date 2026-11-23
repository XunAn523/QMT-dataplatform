from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_hot_slice_has_reserved_resources_and_no_six_core_ceiling() -> None:
    hot = _read("deployment/systemd/data-platform-realtime.slice")
    cold = _read("deployment/systemd/data-platform-realtime-cold.slice")
    assert "CPUQuota=1600%" in hot
    assert "CPUWeight=900" in hot
    assert "MemoryLow=6G" in hot
    assert "MemoryMax=24G" in hot
    assert "IOWeight=900" in hot
    assert "CPUQuota=200%" in cold
    assert "CPUWeight=50" in cold
    assert "IOWeight=50" in cold
    assert "MemoryHigh=12G" in cold
    assert "MemoryMax=14G" in cold
    assert "data-platform-realtime-cold.slice" in _read(
        "deploy/realtime/linux/apply_ws_resource_resilience.sh"
    )
    assert "MemoryHigh=12G MemoryMax=14G" in _read(
        "deploy/realtime/linux/apply_ws_resource_resilience.sh"
    )


def test_ws_and_source_units_have_priority_reservations() -> None:
    for relative in (
        "deployment/systemd/data-platform-realtime-ws-gateway.service",
        "deployment/systemd/data-platform-realtime-ws-gateway-replica.service",
        "deployment/systemd/data-platform-realtime-legacy-gateway.service",
        "deployment/systemd/data-platform-realtime-legacy-gateway-replica.service",
        "deployment/systemd/data-platform-realtime-fitted-gateway.service",
        "deployment/systemd/data-platform-realtime-fitted-gateway-replica.service",
        "deployment/systemd/data-platform-realtime-qmt-source.service",
    ):
        unit = _read(relative)
        assert "CPUWeight=1000" in unit
        assert "IOWeight=1000" in unit
        assert "MemoryLow=" in unit
    for name in ("archive", "checkpoint"):
        unit = _read(f"deployment/systemd/data-platform-realtime-{name}-worker.service")
        assert "Slice=data-platform-realtime-cold.slice" in unit
    assert "MemoryMax=6G" in _read(
        "deployment/systemd/data-platform-realtime-archive-worker.service"
    )
    for name in ("bar-worker", "bar-worker-replica"):
        assert "MemoryMax=4G" in _read(
            f"deployment/systemd/data-platform-realtime-{name}.service"
        )


def test_nginx_recovers_without_enabling_boot_start() -> None:
    dropin = _read(
        "deployment/systemd/nginx.service.d/50-data-platform-realtime-resilience.conf"
    )
    apply = _read("deploy/realtime/linux/apply_ws_resource_resilience.sh")
    assert "Restart=on-failure" in dropin
    assert "RestartSec=1s" in dropin
    assert "systemctl enable" not in apply
    assert "AUTO_START_CHANGED=FALSE" in apply
    assert "WEBSOCKET_RESTARTED=FALSE" in apply
    assert "NGINX_RESTARTED=FALSE" in apply
    assert "stable WebSocket connection count fell" in apply
