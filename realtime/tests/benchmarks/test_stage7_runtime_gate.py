from __future__ import annotations

from scripts.verify.run_qmt_stage7_linux_multiprocess import (
    ACCEPTANCE_SYMBOL,
    FITTED_SOCKET,
    SERVICES,
    TEST_SOURCE_SERVICE,
    _callback,
    _final_systemd_gate,
    _unexpected_runtime_events,
)


def _evidence() -> dict[str, dict[str, str]]:
    return {
        service: {
            "ActiveState": "active",
            "Result": "success",
            "NRestarts": "0",
            "MemoryEventsMax": "0",
            "MemoryEventsOom": "0",
            "MemoryEventsOomKill": "0",
        }
        for service in (*SERVICES, TEST_SOURCE_SERVICE)
    }


def test_stage7_runtime_gate_accepts_only_unchanged_active_services() -> None:
    baseline = _evidence()
    current = _evidence()

    assert _unexpected_runtime_events(baseline, current) == {}
    assert _final_systemd_gate(baseline, current)


def test_stage7_runtime_gate_rejects_restart_and_memory_limit_events() -> None:
    baseline = _evidence()
    current = _evidence()
    current[SERVICES[-1]]["NRestarts"] = "1"
    current[SERVICES[-1]]["MemoryEventsMax"] = "2"

    unexpected = _unexpected_runtime_events(baseline, current)
    assert unexpected[SERVICES[-1]]["NRestarts"]["observed"] == "1"
    assert unexpected[SERVICES[-1]]["MemoryEventsMax"]["observed"] == "2"
    assert not _final_systemd_gate(baseline, current)


def test_stage7_runtime_gate_fails_closed_when_cgroup_evidence_is_missing() -> None:
    baseline = _evidence()
    current = _evidence()
    current[TEST_SOURCE_SERVICE]["MemoryEventsOom"] = "unavailable"

    assert TEST_SOURCE_SERVICE in _unexpected_runtime_events(baseline, current)
    assert not _final_systemd_gate(baseline, current)


def test_stage7_runtime_gate_allows_planned_inactive_cgroup_to_disappear() -> None:
    baseline = _evidence()
    current = _evidence()
    current[SERVICES[3]].update(
        ActiveState="inactive",
        MemoryEventsMax="unavailable",
        MemoryEventsOom="unavailable",
        MemoryEventsOomKill="unavailable",
    )

    assert _unexpected_runtime_events(baseline, current) == {}
    assert not _final_systemd_gate(baseline, current)


def test_stage7_callback_retains_vendor_records_for_legacy_consumers() -> None:
    callback = _callback(
        session_id="session",
        source_sequence=1,
        feed_sequence=1,
        feed="l2_transaction",
    )

    assert callback["symbol"] == ACCEPTANCE_SYMBOL
    assert "vendor_payload" in __import__("json").loads(
        __import__("base64").b64decode(callback["raw_payload_base64"])
    )
    assert FITTED_SOCKET.endswith("/fitted-candidate.sock")
