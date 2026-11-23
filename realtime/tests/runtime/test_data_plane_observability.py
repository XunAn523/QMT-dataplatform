from __future__ import annotations

from pathlib import Path

from realtime.runtime.data_plane_observability import (
    DataPlaneAlertPolicy,
    ProcessObservation,
    collect_data_plane_health,
    evaluate_data_plane_alerts,
    render_prometheus,
)
from realtime.runtime.ipc import IpcTopicSnapshot


def test_data_plane_metrics_are_bounded_low_cardinality(tmp_path: Path) -> None:
    snapshot = collect_data_plane_health(
        process=ProcessObservation(
            role="ws-gateway",
            rss_bytes=100,
            cpu_seconds=2.5,
            open_fd_count=5,
            failure_total=0,
            active_ws_connections=2,
        ),
        ipc_topics=(IpcTopicSnapshot("public-raw", 9, 8, 10),),
        disk_roots={"ipc": tmp_path},
    )
    text = render_prometheus(snapshot)
    assert 'realtime_ipc_utilization_ratio{service="public-raw"} 0.8' in text
    assert str(tmp_path) not in text
    assert snapshot.ready


def test_data_plane_alerts_cover_queue_disk_process_and_failures(tmp_path: Path) -> None:
    snapshot = collect_data_plane_health(
        process=ProcessObservation(
            role="raw-worker",
            rss_bytes=101,
            cpu_seconds=1,
            open_fd_count=11,
            failure_total=1,
        ),
        ipc_topics=(IpcTopicSnapshot("derive-facts", 10, 9, 10),),
        disk_roots={"wal": tmp_path},
    )
    alerts = evaluate_data_plane_alerts(
        snapshot,
        policy=DataPlaneAlertPolicy(
            max_ipc_utilization=0.8,
            min_disk_free_ratio=0.999999,
            max_rss_bytes=100,
            max_open_fd_count=10,
        ),
    )
    assert {item.name for item in alerts} == {
        "ipc_capacity_high",
        "disk_free_low",
        "process_rss_high",
        "process_fd_high",
        "worker_failure",
    }
