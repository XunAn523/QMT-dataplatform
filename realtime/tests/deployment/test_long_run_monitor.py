from __future__ import annotations

from pathlib import Path
import pytest

from scripts.verify.monitor_realtime_production import evaluate


ROOT = Path(__file__).resolve().parents[3]
COMMIT = "a" * 40


def test_cold_monitor_requires_pinned_ready_release_and_bounded_queries(tmp_path, monkeypatch):
    import json
    from scripts.verify import monitor_realtime_production as m
    marker=tmp_path/'marker.json'
    monkeypatch.setattr(m,'COLD_QUERY_RELEASE_MARKER',marker)
    checks,_=m.cold_query_checks(100)
    assert not any(checks.values())
    marker.write_text(json.dumps({'port':28770,'commit':COMMIT}))
    requested=[]
    class Response:
        def __init__(self,value): self.value=value
        def __enter__(self): return self
        def __exit__(self,*a): pass
        def read(self): return json.dumps(self.value).encode()
    def get(url,timeout):
        assert timeout==2
        requested.append(url)
        if url.endswith('/health'):
            return Response({'status':'ok','release_commit':COMMIT,'bar_projection':{'ready':True}})
        return Response({'events':[]} if '/raw/' in url else {'bars':[]})
    monkeypatch.setattr(m.urllib.request,'urlopen',get)
    checks,observed=m.cold_query_checks(100)
    assert all(checks.values()) and len(observed)==2
    assert requested[0].startswith('http://127.0.0.1:28770/')
    assert 'after_cursor=97&limit=1' in requested[1]
    marker.write_text(json.dumps({'port':28770,'commit':'b'*40}))
    checks,_=m.cold_query_checks(100)
    assert not any(checks.values())


@pytest.fixture(autouse=True)
def isolate_host_ingress_configuration(monkeypatch):
    # These are evaluator unit tests, not permission-dependent host probes.
    monkeypatch.setattr('scripts.verify.monitor_realtime_production._secure_ingress_ready', lambda ports: False)
    monkeypatch.setattr('scripts.verify.monitor_realtime_production._plain_ingress_ready', lambda ports: False)


def test_healthy_long_run_snapshot_passes_with_secure_ingress_reported_separately() -> None:
    units = {
        name: {"ActiveState": "active", "MainPID": "1", "NRestarts": "0"}
        for name in (
            "data-platform-realtime-qmt-source.service",
            "data-platform-realtime-ws-gateway.service",
        )
    }
    units["data-platform-realtime-legacy-parquet-writer.service"] = {
        "ActiveState": "active",
        "MainPID": "2",
        "NRestarts": "0",
    }
    units["data-platform-realtime-qmt-datacenter.service"] = {
        "ActiveState": "active", "MainPID": "3", "NRestarts": "0",
        "MemoryCurrent": str(1024**3), "MemoryMax": str(4 * 1024**3),
    }
    checks, observed = evaluate(
        expected_commit=COMMIT,
        units=units,
        releases={
            name: ("b" * 40 if "legacy-parquet-writer" in name else COMMIT)
            for name in units
        },
        listeners={8086, 8087, 26001, 28765, 28766, 28767, 28768, 9108},
        health=[
            {"status": "ready", "release_commit": COMMIT} for _ in range(4)
        ],
        stable_health={"ready": True, "realtime_ready": True},
        metrics={
            "data_platform_realtime_role_up": [1, 1],
            "data_platform_realtime_active_subscription_count": [46],
            "data_platform_realtime_input_gap_total": [7],
            "data_platform_realtime_output_would_block_total": [0],
            "data_platform_realtime_callback_overflow_total": [0],
            "data_platform_realtime_internal_fit_total_latency_samples_total": [10],
            "data_platform_realtime_internal_fit_total_latency_p99_ns": [500_000],
        },
        wal={
            "archive_watermark": 100,
            "derived_offset": 110,
            "journal_high": 110,
            "sealed_high": 100,
            "unsealed_low": 101,
            "live_segments": 2,
            "reclaimable_segments": 1,
            "reclaimed_segments": 3,
            "reclaimed_records": 30,
            "reclamation_age_seconds": 100,
        },
        disk_free_bytes=100 * 1024**3,
        disk_free_inodes=1_000_000,
        slice_memory_current_bytes=4 * 1024**3,
        slice_memory_max_bytes=16 * 1024**3,
        previous_observed={
            "input_gap_total": 7,
            "output_would_block_total": 0,
            "callback_overflow_total": 0,
        },
    )
    assert all(checks.values())
    assert observed["secure_ingress_ready"] == 0
    assert observed["input_gap_delta"] == 0
    assert checks["qmt_datacenter_memory_bounded"]


def test_monitor_accepts_only_pinned_legacy_gateway_partial_release() -> None:
    from scripts.verify.monitor_realtime_production import LEGACY_GATEWAY_UNITS

    legacy_commit = "b" * 40
    units = {
        unit: {"ActiveState": "active", "MainPID": "1", "NRestarts": "0"}
        for unit in LEGACY_GATEWAY_UNITS
    }
    units["data-platform-realtime-qmt-datacenter.service"] = {
        "ActiveState": "active", "MainPID": "2", "NRestarts": "0",
        "MemoryCurrent": str(1024**3), "MemoryMax": str(4 * 1024**3),
    }
    common = dict(
        expected_commit=COMMIT,
        legacy_gateway_commit=legacy_commit,
        units=units,
        releases={unit: (legacy_commit if unit in LEGACY_GATEWAY_UNITS else COMMIT)
                  for unit in units},
        listeners={8086, 8087, 26001, 28765, 28766, 28767, 28768, 9108},
        health=[
            {"status": "ready", "release_commit": commit}
            for commit in (COMMIT, COMMIT, legacy_commit, legacy_commit)
        ],
        stable_health={"ready": True, "realtime_ready": True},
        metrics={"data_platform_realtime_role_up": [1],
                 "data_platform_realtime_internal_fit_total_latency_samples_total": [100],
                 "data_platform_realtime_internal_fit_total_latency_p99_ns": [750_000],
                 "data_platform_realtime_active_subscription_count": [46],
                 "data_platform_realtime_input_gap_total": [0],
                 "data_platform_realtime_output_would_block_total": [0],
                 "data_platform_realtime_callback_overflow_total": [0]},
        wal={"archive_watermark": 100, "derived_offset": 100,
             "journal_high": 100, "sealed_high": 100, "unsealed_low": 101,
             "live_segments": 1, "reclaimable_segments": 0,
             "reclaimed_segments": 0, "reclaimed_records": 0,
             "reclamation_age_seconds": 0},
        disk_free_bytes=100 * 1024**3, disk_free_inodes=1_000_000,
        slice_memory_current_bytes=4 * 1024**3,
        slice_memory_max_bytes=16 * 1024**3,
    )
    checks, _ = evaluate(**common)
    assert checks["release_uniform"] and checks["gateways_ready"]
    wrong = dict(common, releases={**common["releases"],
        "data-platform-realtime-qmt-datacenter.service": legacy_commit})
    checks, _ = evaluate(**wrong)
    assert not checks["release_uniform"]


def test_monitor_detects_release_gap_drop_latency_and_archive_failures() -> None:
    units = {"unit": {"ActiveState": "active", "MainPID": "1", "NRestarts": "1"}}
    checks, _ = evaluate(
        expected_commit=COMMIT,
        units=units,
        releases={"unit": "b" * 40},
        listeners=set(REQUIRED_PORTS := (8086, 8087, 26001, 28765, 28766, 28767, 28768, 9108)),
        health=[{"status": "ready", "release_commit": COMMIT} for _ in range(4)],
        stable_health={"ready": True, "realtime_ready": True},
        metrics={
            "data_platform_realtime_role_up": [1],
            "data_platform_realtime_active_subscription_count": [0],
            "data_platform_realtime_input_gap_total": [1],
            "data_platform_realtime_output_would_block_total": [1],
            "data_platform_realtime_callback_overflow_total": [1],
            "data_platform_realtime_internal_fit_total_latency_samples_total": [1],
            "data_platform_realtime_internal_fit_total_latency_p99_ns": [1_000_001],
        },
        wal={
            "archive_watermark": 90,
            "derived_offset": 90,
            "journal_high": 110,
            "sealed_high": 100,
            "unsealed_low": 101,
            "live_segments": 2,
            "reclaimable_segments": 1,
            "reclaimed_segments": 3,
            "reclaimed_records": 30,
            "reclamation_age_seconds": 901,
        },
        disk_free_bytes=1,
        disk_free_inodes=1,
        slice_memory_current_bytes=15 * 1024**3,
        slice_memory_max_bytes=16 * 1024**3,
    )
    assert REQUIRED_PORTS
    assert not checks["no_unit_restarts"]
    assert not checks["release_uniform"]
    assert not checks["source_subscribed"]
    assert not checks["no_input_gap"]
    assert not checks["no_live_publish_drop"]
    assert not checks["no_callback_overflow"]
    assert not checks["worker_processing_p99_bounded"]
    assert not checks["cold_archive_caught_up"]
    # Archive lag and a WAL gap are independent: the active partial segment is
    # safe when it starts immediately after the highest sealed evidence.
    assert checks["wal_sequence_boundary_safe"]
    assert not checks["wal_reclamation_progressing"]
    assert not checks["wal_disk_free"]
    assert not checks["slice_memory_bounded"]
    assert not checks["qmt_datacenter_memory_bounded"]


def test_monitor_install_is_cold_path_boot_persistent_and_alerted() -> None:
    installer = (ROOT / "deploy/realtime/linux/install_realtime_long_run_monitor.sh").read_text()
    service = (ROOT / "deployment/systemd/data-platform-realtime-long-run-monitor.service").read_text()
    timer = (ROOT / "deployment/systemd/data-platform-realtime-long-run-monitor.timer").read_text()
    rules = (ROOT / "deployment/prometheus/data-platform-realtime.rules.yml").read_text()
    alert = (ROOT / "deployment/systemd/data-platform-realtime-alert@.service").read_text()
    assert "OnUnitActiveSec=5min" in timer
    assert "OnActiveSec=5min" in timer
    assert "WantedBy=timers.target" in timer
    assert "IOSchedulingClass=idle" in service
    assert "systemctl enable --now data-platform-realtime-long-run-monitor.timer" in installer
    assert "AUTO_START_ENABLED=TRUE" in installer
    assert "/etc/data-platform/realtime/prometheus/data-platform-realtime.rules.yml" in installer
    assert "RealtimeLongRunMonitorFailed" in rules
    assert "RealtimeColdArchiveLag" in rules
    assert "RealtimeSafeWalReclamationStalled" in rules
    assert 'data_platform_realtime_monitor_check{check="all_units_active"}' in rules
    assert "node_systemd_service_restart_total" not in rules
    assert "node_systemd_unit_memory_current_bytes" not in rules
    assert "OnFailure=data-platform-realtime-alert@%n.service" in service
    assert "dispatch_realtime_alert.py" in installer
    assert "ProtectSystem=strict" in alert
    assert "ReadWritePaths=/var/lib/data-platform/realtime/alerts" in alert
    assert "--unit %i" in alert
    assert "--unit %I" not in alert
    hotfix = (ROOT / "deploy/realtime/linux/hotfix_realtime_long_run_monitor.sh").read_text()
    assert "DATA_SERVICES_RESTARTED=FALSE" in hotfix


def test_monitor_covers_every_running_realtime_compatibility_unit() -> None:
    monitor = (ROOT / "scripts/verify/monitor_realtime_production.py").read_text()
    for unit in (
        "data-platform-realtime-legacy-api-replica.service",
        "data-platform-realtime-legacy-api.service",
        "data-platform-realtime-legacy-factor-api-replica.service",
        "data-platform-realtime-legacy-factor-api.service",
        "data-platform-realtime-legacy-parquet-writer.service",
    ):
        assert unit in monitor
