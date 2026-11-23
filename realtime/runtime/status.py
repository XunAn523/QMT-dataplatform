"""Pure renderer for the bounded read-only realtime status command."""

from __future__ import annotations

import json
from typing import Any

from realtime.runtime.health import RealtimeHealthSnapshot


def status_document(snapshot: RealtimeHealthSnapshot) -> dict[str, Any]:
    """Return a JSON-safe status document with no owner/cold control capability."""
    return {
        "contract_version": "realtime_runtime_status.v2",
        "poller": {
            "main_pid": snapshot.poller_mainpid,
            "state": snapshot.poller_state.value,
            "active_generation": snapshot.active_generation,
            "owner_ready": snapshot.poller_owner_ready,
        },
        "raw_realtime": {
            "ready": snapshot.raw_realtime_ready,
            "diagnostic_service_available": snapshot.diagnostic_service_available,
            "lane_freshness_seconds": dict(snapshot.lane_freshness_seconds),
        },
        "metrics": [sample.to_prometheus_line() for sample in snapshot.metrics],
    }


def render_status_json(snapshot: RealtimeHealthSnapshot) -> str:
    """Render deterministic one-line JSON suitable for a read-only local status command."""
    return json.dumps(status_document(snapshot), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
