from __future__ import annotations

import json
from pathlib import Path

import pytest

from realtime.control_plane import OwnerGuardSnapshot
from realtime.deployment import BlueGreenError, evaluate_candidate, load_candidate


COMMIT = "a" * 40
UNITS = (
    "data-platform-realtime-raw-worker.service",
    "data-platform-realtime-l2-worker.service",
)
ROLES = (("raw-worker", "r0"), ("l2-worker", "s0-r0"))


def _manifest(tmp_path: Path, **changes: object) -> Path:
    document: dict[str, object] = {
        "version": "qmt-blue-green.v1",
        "color": "green",
        "release_commit": COMMIT,
        "upstream_snippet": "/etc/data-platform/realtime/nginx/upstreams/green.conf",
        "health_urls": [
            "http://127.0.0.1:28775/healthz",
            "http://127.0.0.1:28776/healthz",
        ],
        "systemd_units": list(UNITS),
        "required_role_replicas": [list(item) for item in ROLES],
        "expected_owner_instance_id": "windows:qmt-prod-a",
        "public_paths": ["/ws/raw", "/ws/l2-book", "/ws/bars"],
        "maximum_internal_fit_p99_ns": 10_000_000,
    }
    document.update(changes)
    path = tmp_path / "candidate.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _owner(**changes: object) -> OwnerGuardSnapshot:
    values: dict[str, object] = {
        "source_id": "qmt",
        "source_profile_ref": "qmt-prod-v1",
        "catalog_status": "enabled",
        "owner_instance_id": "windows:qmt-prod-a",
        "lease_id": "lease-1",
        "lease_valid": True,
        "lease_remaining_ms": 10_000,
        "active_session_id": "session-1",
        "source_generation": 7,
    }
    values.update(changes)
    return OwnerGuardSnapshot(**values)  # type: ignore[arg-type]


def _health(replica: str, **changes: object) -> dict[str, object]:
    value: dict[str, object] = {
        "status": "ready",
        "deployment_color": "green",
        "release_commit": COMMIT,
        "replica": replica,
    }
    value.update(changes)
    return value


def _metrics(p99: int = 500_000) -> str:
    return "\n".join(
        (
            '# TYPE data_platform_realtime_role_up gauge',
            'data_platform_realtime_role_up{role="raw-worker",replica="r0"} 1',
            'data_platform_realtime_role_up{role="l2-worker",replica="s0-r0"} 1',
            f'data_platform_realtime_internal_fit_total_latency_p99_ns{{role="l2-worker",replica="s0-r0"}} {p99}',
        )
    )


def test_candidate_passes_only_with_matching_health_owner_units_and_fit_latency(
    tmp_path: Path,
) -> None:
    candidate = load_candidate(_manifest(tmp_path))
    evaluate_candidate(
        candidate,
        health_documents=(_health("r0"), _health("r1")),
        active_units=set(UNITS),
        metrics_text=_metrics(),
        owner=_owner(),
    )


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("public_paths", ["/ws/l2-book"]),
        ("health_urls", ["http://192.0.2.1:28775/healthz"] * 2),
        ("upstream_snippet", "/tmp/green.conf"),
        ("release_commit", "short"),
    ),
)
def test_manifest_rejects_contract_or_path_drift(
    tmp_path: Path, field: str, value: object
) -> None:
    with pytest.raises(BlueGreenError):
        load_candidate(_manifest(tmp_path, **{field: value}))


def test_candidate_rejects_wrong_release_or_duplicate_gateway(tmp_path: Path) -> None:
    candidate = load_candidate(_manifest(tmp_path))
    with pytest.raises(BlueGreenError, match="health identity|replicas"):
        evaluate_candidate(
            candidate,
            health_documents=(_health("r0"), _health("r0")),
            active_units=set(UNITS),
            metrics_text=_metrics(),
            owner=_owner(),
        )


def test_candidate_rejects_stale_owner_missing_unit_or_slow_fit(tmp_path: Path) -> None:
    candidate = load_candidate(_manifest(tmp_path))
    common = {
        "health_documents": (_health("r0"), _health("r1")),
        "active_units": set(UNITS),
        "metrics_text": _metrics(),
        "owner": _owner(),
    }
    with pytest.raises(BlueGreenError, match="unit"):
        evaluate_candidate(candidate, **{**common, "active_units": {UNITS[0]}})
    with pytest.raises(BlueGreenError, match="owner"):
        evaluate_candidate(
            candidate, **{**common, "owner": _owner(lease_valid=False)}
        )
    with pytest.raises(BlueGreenError, match="P99"):
        evaluate_candidate(candidate, **{**common, "metrics_text": _metrics(10_000_001)})


def test_switch_and_rollback_are_atomic_and_do_not_stop_old_services() -> None:
    root = Path(__file__).parents[3]
    switch = (
        root / "deploy" / "realtime" / "linux" / "switch_realtime_upstream.sh"
    ).read_text(encoding="utf-8")
    rollback = (
        root / "deploy" / "realtime" / "linux" / "rollback_realtime_upstream.sh"
    ).read_text(encoding="utf-8")
    nginx = (
        root / "deployment" / "nginx" / "data-platform-realtime.conf"
    ).read_text(encoding="utf-8")
    assert "qmt-blue-green-approved" in switch
    assert "verify_qmt_blue_green_candidate.py" in switch
    assert "mv -Tf" in switch and "nginx -t" in switch
    assert "active upstream was restored" in switch
    assert "OLD_SERVICES_STOPPED=FALSE" in switch
    assert "refusing ambiguous rollback" in rollback
    assert "SERVICES_STOPPED=FALSE" in rollback
    assert "systemctl stop" not in switch + rollback
    assert "include /etc/data-platform/realtime/nginx/upstreams/active.conf;" in nginx
