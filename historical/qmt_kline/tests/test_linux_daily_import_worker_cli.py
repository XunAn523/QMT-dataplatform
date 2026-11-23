from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from historical.qmt_kline.contracts.common import atomic_json, read_json
from historical.qmt_kline.importer.linux_daily_import_worker_cli import (
    AUTOMATION_CONFIRMATION,
    AUTOMATION_CONFIRM_ENV,
    run_next,
)
from historical.qmt_kline.importer.linux_daily_inbox_cli import QUEUE_CONTRACT
from historical.qmt_kline.importer.clickhouse_daily_adapter import SingleWriterBusy


def environment(password="secret-value"):
    return {
        AUTOMATION_CONFIRM_ENV: AUTOMATION_CONFIRMATION,
        "CLICKHOUSE_URL": "http://127.0.0.1:8123",
        "CLICKHOUSE_DATABASE": "qmt_history_dev",
        "CLICKHOUSE_USER": "default",
        "CLICKHOUSE_PASSWORD": password,
        "QMT_DAILY_CLICKHOUSE_LOCK_PATH": str(Path.cwd() / "qmt.lock"),
    }


def queue_file(tmp_path, *, status="READY_FOR_PREFLIGHT"):
    path = tmp_path / "queue.json"
    run_id = "daily_20260831_20260901T150000_aaaaaaaaaa"
    atomic_json(path, {"schema_version": 1, "contract": QUEUE_CONTRACT,
                       "runs": {run_id: {
                           "run_id": run_id, "target_trade_date": "20260831",
                           "delivery_dir": str(tmp_path / run_id),
                           "manifest_sha256": "a" * 64, "status": status}},
                       "updated_at": "test"})
    return path, run_id


def local(run_id):
    return {"run_id": run_id, "manifest_sha256": "a" * 64,
            "universe": {"source": "sector", "acceptance_smoke": False}}


class Transport:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class Adapter:
    classification = "NEW_RUN"
    execute_calls = 0
    lightweight_audit_calls = 0

    def __init__(self, *_args, **_kwargs):
        pass

    def safety_preflight(self, _delivery, *, validated_delivery=None):
        return ({"run_classification": self.classification}, "sealed-evidence")

    def execute(
        self, _delivery, *, require_new_run, approved_manifest_sha256,
        validated_delivery,
    ):
        assert require_new_run is True
        assert approved_manifest_sha256 == "a" * 64
        assert validated_delivery == "sealed-evidence"
        type(self).execute_calls += 1
        return SimpleNamespace(
            state="PUBLISHED", ack_eligible=True,
            reconciliation={
                "status": "PASS", "exact_signature_diff": {
                    "expected_only": 0, "actual_only": 0,
                },
            },
        )

    def lightweight_audit(
        self, _delivery, reconciliation, *, validated_delivery,
    ):
        assert reconciliation["status"] == "PASS"
        assert validated_delivery == "sealed-evidence"
        type(self).lightweight_audit_calls += 1
        return {"run_id": "daily_20260831_20260901T150000_aaaaaaaaaa",
                "status": "PASS", "audit_profile": "INCREMENTAL_LIGHTWEIGHT",
                "ack_state": "ACK_READY", "ack_eligible": True}

    def audit(self, _delivery):
        pytest.fail("normal incremental path must not run full audit")


def dependencies(tmp_path, run_id, adapter=Adapter):
    transport = Transport()
    return transport, {
        "local_inspector": lambda *_: local(run_id),
        "health_checker": lambda *_: {"status": "PASS"},
        "transport_factory": lambda _config: transport,
        "adapter_factory": adapter,
    }


def test_confirmation_gate_precedes_delivery_and_network(tmp_path):
    queue_path, _ = queue_file(tmp_path)
    with pytest.raises(ValueError, match="confirmation"):
        run_next(queue_path, {}, local_inspector=lambda *_: pytest.fail("no local read"),
                 transport_factory=lambda *_: pytest.fail("no network"))


def test_new_run_executes_then_audits_and_reaches_ack_ready(tmp_path):
    Adapter.execute_calls = Adapter.lightweight_audit_calls = 0
    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id)
    events = []
    result = run_next(queue_path, environment(), progress=events.append, **kwargs)
    assert result["status"] == result["ack_state"] == "ACK_READY"
    assert result["published_state"] == "PUBLISHED"
    assert result["audit_evidence"]["run_id"] == run_id
    assert Adapter.execute_calls == Adapter.lightweight_audit_calls == 1
    assert transport.closed
    assert read_json(queue_path)["runs"][run_id]["audit_status"] == "PASS"
    assert list(result["stage_timings_seconds"]) == [
        "local_inspection", "clickhouse_health", "safety_preflight", "execute",
        "lightweight_evidence_audit",
    ]


def test_reconcile_evidence_is_persisted_before_lightweight_audit(tmp_path):
    queue_path, run_id = queue_file(tmp_path)

    class ObservingAdapter(Adapter):
        def lightweight_audit(
            self, delivery, reconciliation, *, validated_delivery,
        ):
            pending = read_json(queue_path)["runs"][run_id]
            assert pending["status"] == "PUBLISHED_PENDING_AUDIT"
            assert pending["published_state"] == "PUBLISHED"
            assert pending["reconciliation_evidence"] == reconciliation
            from historical.qmt_kline.contracts.daily_ack import canonical_sha256
            assert pending["reconciliation_evidence_sha256"] == canonical_sha256(
                reconciliation
            )
            return super().lightweight_audit(
                delivery, reconciliation, validated_delivery=validated_delivery
            )

    transport, kwargs = dependencies(tmp_path, run_id, ObservingAdapter)
    events = []
    result = run_next(
        queue_path, environment(), progress=events.append, **kwargs
    )
    assert result["status"] == "ACK_READY"
    assert result["audit_profile"] == "INCREMENTAL_LIGHTWEIGHT"
    assert transport.closed
    assert [(item["event"], item["stage"]) for item in events] == [
        (event, stage)
        for stage in (
            "LOCAL_INSPECTION", "CLICKHOUSE_HEALTH", "SAFETY_PREFLIGHT", "EXECUTE",
            "LIGHTWEIGHT_EVIDENCE_AUDIT",
        )
        for event in ("STAGE_START", "STAGE_COMPLETE")
    ]


def test_corrupt_reconcile_evidence_readback_stops_before_audit(
    tmp_path, monkeypatch,
):
    from historical.qmt_kline.importer import linux_daily_import_worker_cli as worker

    queue_path, run_id = queue_file(tmp_path)
    original_save = worker._save_queue

    def corrupt_after_save(path, queue):
        original_save(path, queue)
        record = queue["runs"].get(run_id)
        if isinstance(record, dict) and record.get("status") == "PUBLISHED_PENDING_AUDIT":
            persisted = read_json(path)
            persisted["runs"][run_id]["reconciliation_evidence"]["status"] = "FAIL"
            atomic_json(path, persisted)

    monkeypatch.setattr(worker, "_save_queue", corrupt_after_save)

    class NoAuditAdapter(Adapter):
        def lightweight_audit(self, *_args, **_kwargs):
            pytest.fail("corrupt persisted evidence must block lightweight audit")

    transport, kwargs = dependencies(tmp_path, run_id, NoAuditAdapter)
    with pytest.raises(RuntimeError, match="failed readback"):
        run_next(queue_path, environment(), **kwargs)
    assert read_json(queue_path)["runs"][run_id]["status"] == "IMPORT_REQUIRES_REVIEW"
    assert transport.closed


def test_published_pending_audit_resumes_without_execute(tmp_path):
    class PublishedAdapter(Adapter):
        classification = "ALREADY_PUBLISHED"
        execute_calls = 0
        lightweight_audit_calls = 0

    queue_path, run_id = queue_file(tmp_path, status="PUBLISHED_PENDING_AUDIT")
    queue = read_json(queue_path)
    reconciliation = {
        "status": "PASS",
        "exact_signature_diff": {"expected_only": 0, "actual_only": 0},
    }
    from historical.qmt_kline.contracts.daily_ack import canonical_sha256
    queue["runs"][run_id]["reconciliation_evidence"] = reconciliation
    queue["runs"][run_id]["reconciliation_evidence_sha256"] = canonical_sha256(
        reconciliation
    )
    atomic_json(queue_path, queue)
    transport, kwargs = dependencies(tmp_path, run_id, PublishedAdapter)
    result = run_next(queue_path, environment(), **kwargs)
    assert result["status"] == "ACK_READY"
    assert PublishedAdapter.execute_calls == 0
    assert PublishedAdapter.lightweight_audit_calls == 1
    assert transport.closed


def test_already_published_without_persisted_reconcile_requires_review(tmp_path):
    class PublishedAdapter(Adapter):
        classification = "ALREADY_PUBLISHED"

    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id, PublishedAdapter)
    with pytest.raises(RuntimeError, match="trusted incremental reconcile evidence"):
        run_next(queue_path, environment(), **kwargs)
    assert read_json(queue_path)["runs"][run_id]["status"] == "IMPORT_REQUIRES_REVIEW"
    assert transport.closed


@pytest.mark.parametrize("classification", ["FAILED_RETRY", "CONFLICT"])
def test_unsafe_preflight_states_require_review_without_execute(tmp_path, classification):
    class UnsafeAdapter(Adapter):
        execute_calls = 0

        def safety_preflight(self, _delivery, *, validated_delivery=None):
            return ({"run_classification": classification}, "sealed-evidence")

        def execute(self, *_args, **_kwargs):
            type(self).execute_calls += 1

    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id, UnsafeAdapter)
    with pytest.raises(RuntimeError, match=classification):
        run_next(queue_path, environment(), **kwargs)
    record = read_json(queue_path)["runs"][run_id]
    assert record["status"] == "IMPORT_REQUIRES_REVIEW"
    assert UnsafeAdapter.execute_calls == 0 and transport.closed


def test_reviewed_failed_run_requires_explicit_id_and_empty_live_rows(tmp_path):
    class RetryAdapter(Adapter):
        execute_calls = 0
        live_rows = 0

        def safety_preflight(self, _delivery, *, validated_delivery=None):
            return ({"run_classification": "FAILED_RETRY",
                     "ledger_latest_state": "FAILED",
                     "current_run_raw_rows": {"1m": self.live_rows}},
                    "sealed-evidence")

        def execute(self, _delivery, *, require_new_run,
                    approved_manifest_sha256, validated_delivery):
            assert require_new_run is False
            type(self).execute_calls += 1
            return SimpleNamespace(state="PUBLISHED", ack_eligible=True,
                                   reconciliation={"status": "PASS"})

    queue_path, run_id = queue_file(tmp_path, status="IMPORT_REQUIRES_REVIEW")
    transport, kwargs = dependencies(tmp_path, run_id, RetryAdapter)
    assert run_next(queue_path, environment(), **kwargs)["status"] == "NO_READY_DELIVERY"
    with pytest.raises(ValueError, match="reviewed run"):
        run_next(queue_path, environment(), recover_run_id="wrong", **kwargs)
    RetryAdapter.live_rows = 1
    with pytest.raises(RuntimeError, match="FAILED_RETRY"):
        run_next(queue_path, environment(), recover_run_id=run_id, **kwargs)
    assert RetryAdapter.execute_calls == 0
    RetryAdapter.live_rows = 0
    result = run_next(queue_path, environment(), recover_run_id=run_id, **kwargs)
    assert result["status"] == "ACK_READY"
    assert RetryAdapter.execute_calls == 1


def test_durable_publication_failed_retry_resumes_and_audits(tmp_path):
    class ResumeAdapter(Adapter):
        execute_calls = 0

        def safety_preflight(self, _delivery, *, validated_delivery=None):
            return ({"run_classification": "FAILED_RETRY",
                     "publication_resume_required": True}, "sealed-evidence")

        def execute(
            self, _delivery, *, require_new_run, approved_manifest_sha256,
            validated_delivery,
        ):
            assert require_new_run is False
            assert approved_manifest_sha256 == "a" * 64
            assert validated_delivery == "sealed-evidence"
            type(self).execute_calls += 1
            return SimpleNamespace(
                state="PUBLISHED", ack_eligible=True,
                reconciliation={"status": "PASS", "exact_signature_diff": {
                    "expected_only": 0, "actual_only": 0,
                }},
            )

    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id, ResumeAdapter)
    result = run_next(queue_path, environment(), **kwargs)
    assert result["status"] == "ACK_READY"
    assert ResumeAdapter.execute_calls == 1
    assert transport.closed


def test_failure_is_redacted_and_not_automatically_retried(tmp_path):
    class FailingAdapter(Adapter):
        def execute(self, *_args, **_kwargs):
            raise ValueError("bad secret-value request")

    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id, FailingAdapter)
    with pytest.raises(RuntimeError, match="REDACTED"):
        run_next(queue_path, environment(), **kwargs)
    record = read_json(queue_path)["runs"][run_id]
    assert record["status"] == "IMPORT_REQUIRES_REVIEW"
    assert "secret-value" not in record["last_error"]
    assert run_next(queue_path, environment(),
                    local_inspector=lambda *_: pytest.fail("must not inspect")) == {
                        "status": "NO_READY_DELIVERY"}
    assert transport.closed


def test_no_ready_delivery_does_not_construct_transport(tmp_path):
    queue_path, _ = queue_file(tmp_path, status="ACK_READY")
    assert run_next(
        queue_path, environment(),
        local_inspector=lambda *_: pytest.fail("must not inspect"),
        transport_factory=lambda *_: pytest.fail("must not connect")) == {
        "status": "NO_READY_DELIVERY"}


def test_daily_waits_for_backfill_writer_instead_of_entering_review(tmp_path):
    class BusyOnceAdapter(Adapter):
        attempts = 0

        def safety_preflight(self, delivery, *, validated_delivery=None):
            type(self).attempts += 1
            if type(self).attempts == 1:
                raise SingleWriterBusy("backfill owns writer")
            return super().safety_preflight(
                delivery, validated_delivery=validated_delivery
            )

    BusyOnceAdapter.attempts = 0
    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id, BusyOnceAdapter)
    events = []
    result = run_next(
        queue_path, environment(), progress=events.append,
        writer_wait_seconds=5, writer_poll_seconds=0,
        **kwargs,
    )

    assert result["status"] == "ACK_READY"
    assert BusyOnceAdapter.attempts == 2
    assert read_json(queue_path)["runs"][run_id]["status"] == "ACK_READY"
    assert any(event["event"] == "WRITER_LOCK_WAIT" for event in events)


def test_daily_writer_wait_timeout_keeps_delivery_retryable(tmp_path):
    class AlwaysBusyAdapter(Adapter):
        def safety_preflight(self, *_args, **_kwargs):
            raise SingleWriterBusy("backfill owns writer")

    queue_path, run_id = queue_file(tmp_path)
    transport, kwargs = dependencies(tmp_path, run_id, AlwaysBusyAdapter)
    result = run_next(
        queue_path, environment(), writer_wait_seconds=0,
        writer_poll_seconds=0, **kwargs,
    )

    assert result["status"] == "WAITING_FOR_WRITER"
    assert result["queue_status"] == "READY_FOR_PREFLIGHT"
    record = read_json(queue_path)["runs"][run_id]
    assert record["status"] == "READY_FOR_PREFLIGHT"
    assert record["writer_wait_status"] == "WAITING_FOR_WRITER"


@pytest.mark.parametrize('stage', ['safety_preflight', 'execute', 'lightweight_audit'])
def test_real_writer_lock_collision_preserves_resume_stage(tmp_path, stage):
    from ..importer.clickhouse_daily_adapter import SingleWriterGuard
    lock_path = tmp_path / 'shared.lock'
    guard = SingleWriterGuard(lock_path)

    class ContendedAdapter(Adapter):
        def safety_preflight(self, delivery, **kwargs):
            if stage == 'safety_preflight':
                with SingleWriterGuard(lock_path):
                    pass
            return super().safety_preflight(delivery, **kwargs)

        def execute(self, delivery, **kwargs):
            if stage == 'execute':
                with SingleWriterGuard(lock_path):
                    pass
            return super().execute(delivery, **kwargs)

        def lightweight_audit(self, delivery, reconciliation, **kwargs):
            if stage == 'lightweight_audit':
                with SingleWriterGuard(lock_path):
                    pass
            return super().lightweight_audit(delivery, reconciliation, **kwargs)

    queue_path, run_id = queue_file(tmp_path)
    _, kwargs = dependencies(tmp_path, run_id, ContendedAdapter)
    with guard:
        result = run_next(queue_path, environment(), writer_wait_seconds=0, **kwargs)
    assert result['status'] == 'WAITING_FOR_WRITER'
    expected = 'PUBLISHED_PENDING_AUDIT' if stage == 'lightweight_audit' else 'READY_FOR_PREFLIGHT'
    assert read_json(queue_path)['runs'][run_id]['status'] == expected
    class ResumedAdapter(Adapter):
        classification = 'ALREADY_PUBLISHED' if stage == 'lightweight_audit' else 'NEW_RUN'
    _, kwargs = dependencies(tmp_path, run_id, ResumedAdapter)
    assert run_next(queue_path, environment(), **kwargs)['status'] == 'ACK_READY'
