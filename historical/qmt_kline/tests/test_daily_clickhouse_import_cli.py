from __future__ import annotations

import io
import json
import ast
import re
from importlib.metadata import version as installed_version
from pathlib import Path
from types import SimpleNamespace

import pytest

from historical.qmt_kline.importer import daily_clickhouse_import_cli as cli


APPROVAL = "FIRST_REAL_DAILY_IMPORT_APPROVED"


class StubAdapter:
    execute_calls = 0

    def __init__(self, *_args, **_kwargs):
        pass

    def preflight(self, _delivery):
        return {
            "run_classification": "NEW_RUN",
            "ledger_latest_state": None,
            "current_state_version": 0,
            "current_run_raw_rows": {period: 0 for period in cli.RAW_TABLES},
            "raw_plan_totals": {"insert_rows": 2, "skip_rows": 0,
                                "new_revision_rows": 2, "reuse_revision_rows": 0},
            "universe_action": "INSERT",
            "routes": [{"route": "1m/none", "input_rows": 2,
                        "insert_rows": 2, "skip_rows": 0,
                        "new_revision_rows": 2, "reuse_revision_rows": 0}],
        }

    def execute(self, _delivery, *, require_new_run, approved_manifest_sha256):
        assert require_new_run is True
        assert approved_manifest_sha256 == "a" * 64
        type(self).execute_calls += 1
        return type("Result", (), {
            "run_id": "run-1", "state": "PUBLISHED", "ack_eligible": True,
            "reconciliation": {"status": "PASS"},
        })()


def _env(password="super-secret"):
    return {
        "CLICKHOUSE_URL": "http://127.0.0.1:8123",
        "CLICKHOUSE_DATABASE": "qmt_history_dev",
        "CLICKHOUSE_USER": "default",
        "CLICKHOUSE_PASSWORD": password,
        "QMT_DAILY_CLICKHOUSE_LOCK_PATH": str(Path.cwd() / "test-qmt.lock"),
    }


def test_default_and_execute_gates_fail_before_adapter(tmp_path):
    StubAdapter.execute_calls = 0
    for args in (
        ["--delivery", str(tmp_path)],
        ["--delivery", str(tmp_path), "--execute"],
        ["--delivery", str(tmp_path), "--execute", "--first-real-daily"],
    ):
        out, err = io.StringIO(), io.StringIO()
        assert cli.main(
            args, environ=_env(), stdout=out, stderr=err,
            adapter_factory=StubAdapter, local_inspector=lambda *_: {},
            health_checker=lambda *_: {}, transport_factory=lambda *_: object(),
        ) != 0
    assert StubAdapter.execute_calls == 0


def test_dry_run_is_local_and_never_constructs_transport(tmp_path):
    used = []
    out = io.StringIO()
    code = cli.main(
        ["--delivery", str(tmp_path), "--dry-run"], environ={}, stdout=out,
        stderr=io.StringIO(), local_inspector=lambda *_: {"run_id": "run-1"},
        transport_factory=lambda *_: used.append(True),
    )
    assert code == 0 and not used
    assert json.loads(out.getvalue())["mode"] == "DRY_RUN"


def test_preflight_never_executes_and_execute_requires_new_run(tmp_path):
    StubAdapter.execute_calls = 0
    out = io.StringIO()
    common = {
        "environ": _env(), "stdout": out, "stderr": io.StringIO(),
        "adapter_factory": StubAdapter, "local_inspector": lambda *_: {
            "manifest_sha256": "a" * 64,
            "universe": {"source": "sector", "acceptance_smoke": False},
        },
        "health_checker": lambda *_: {"status": "PASS"},
        "transport_factory": lambda *_: object(),
    }
    assert cli.main(["--delivery", str(tmp_path), "--preflight"], **common) == 0
    assert StubAdapter.execute_calls == 0

    class PublishedAdapter(StubAdapter):
        def preflight(self, delivery):
            value = super().preflight(delivery)
            value["run_classification"] = "ALREADY_PUBLISHED"
            return value

    common["adapter_factory"] = PublishedAdapter
    assert cli.main([
        "--delivery", str(tmp_path), "--execute", "--first-real-daily",
        "--confirm", APPROVAL, "--approved-manifest-sha256", "a" * 64,
    ], **common) != 0
    assert StubAdapter.execute_calls == 0


def test_approved_execute_calls_adapter_once_and_redacts_credentials(tmp_path):
    StubAdapter.execute_calls = 0
    out, err = io.StringIO(), io.StringIO()
    code = cli.main([
        "--delivery", str(tmp_path), "--execute", "--first-real-daily",
        "--confirm", APPROVAL, "--approved-manifest-sha256", "a" * 64,
    ], environ=_env(), stdout=out, stderr=err, adapter_factory=StubAdapter,
        local_inspector=lambda *_: {
            "run_id": "run-1",
            "manifest_sha256": "a" * 64,
            "universe": {"source": "sector", "acceptance_smoke": False},
        },
        health_checker=lambda *_: {"status": "PASS"},
        transport_factory=lambda *_: object())
    assert code == 0 and StubAdapter.execute_calls == 1
    assert "super-secret" not in out.getvalue() + err.getvalue()
    assert json.loads(out.getvalue().splitlines()[-1])["ack_eligible"] is True


def test_first_real_rejects_acceptance_smoke(tmp_path):
    StubAdapter.execute_calls = 0
    code = cli.main([
        "--delivery", str(tmp_path), "--execute", "--first-real-daily",
        "--confirm", APPROVAL, "--approved-manifest-sha256", "a" * 64,
    ], environ=_env(), stdout=io.StringIO(), stderr=io.StringIO(),
        adapter_factory=StubAdapter,
        local_inspector=lambda *_: {
            "manifest_sha256": "a" * 64,
            "universe": {"source": "acceptance_smoke", "acceptance_smoke": True},
        }, health_checker=lambda *_: {"status": "PASS"},
        transport_factory=lambda *_: object())
    assert code != 0 and StubAdapter.execute_calls == 0


def test_errors_are_nonzero_and_password_is_redacted(tmp_path):
    def fail(*_args):
        raise ValueError("bad super-secret delivery")

    out, err = io.StringIO(), io.StringIO()
    code = cli.main(
        ["--delivery", str(tmp_path), "--preflight"], environ=_env(),
        stdout=out, stderr=err, local_inspector=fail,
    )
    assert code != 0
    assert "super-secret" not in err.getvalue()
    assert "[REDACTED]" in err.getvalue()


def test_config_requires_explicit_environment_and_health_checks_all_tables():
    config = cli.config_from_environment(_env())
    assert config.endpoint == "http://127.0.0.1:8123/"
    assert config.database == "qmt_history_dev"
    assert config.insert_batch_rows == 10_000
    assert config.read_timeout >= 900

    class HealthTransport:
        def query_rows(self, sql, _params):
            if "version()" in sql:
                return [{"version": "26.4.2.10", "timezone": "Asia/Shanghai"}]
            if "system.databases" in sql:
                return [{"name": "qmt_history_dev"}]
            return [{"name": name, "engine": "MergeTree"}
                    for name in cli.EXPECTED_TABLES]

    health = cli.check_clickhouse_health(HealthTransport(), config)
    assert health["status"] == "PASS"
    assert set(health["tables"]) == set(cli.EXPECTED_TABLES)
    assert health["insert_batch_rows"] == 10_000


@pytest.mark.parametrize("rows", ["50000", "100000", "200000"])
def test_config_accepts_only_reviewed_benchmark_batch_candidates(rows):
    config = cli.config_from_environment({
        **_env(), "QMT_DAILY_INSERT_BATCH_ROWS": rows,
    })
    assert config.insert_batch_rows == int(rows)


@pytest.mark.parametrize("rows", ["0", "75000", "200001", "not-an-integer"])
def test_config_rejects_unreviewed_insert_batch_values(rows):
    with pytest.raises(ValueError, match="QMT_DAILY_INSERT_BATCH_ROWS"):
        cli.config_from_environment({
            **_env(), "QMT_DAILY_INSERT_BATCH_ROWS": rows,
        })


@pytest.mark.parametrize("url", [
    "http://60.190.249.91:8123", "http://default:secret@127.0.0.1:8123",
    "http://127.0.0.1:8123?password=secret", "ftp://127.0.0.1:8123",
])
def test_unsafe_endpoint_rejected_without_network(url):
    with pytest.raises(ValueError):
        cli.config_from_environment({**_env(), "CLICKHOUSE_URL": url})


@pytest.mark.parametrize("error", [
    "delivery manifest SHA mismatch", "delivery v3 version mismatch",
])
def test_invalid_delivery_stops_before_transport(tmp_path, error):
    def fail(*_args):
        raise ValueError(error)

    def no_transport(*_args):
        pytest.fail("invalid delivery must not construct transport")

    assert cli.main([
        "--delivery", str(tmp_path), "--execute", "--first-real-daily",
        "--confirm", APPROVAL, "--approved-manifest-sha256", "a" * 64,
    ], environ=_env(), local_inspector=fail, transport_factory=no_transport,
        stdout=io.StringIO(), stderr=io.StringIO()) == 1


def test_local_validation_real_fixture_and_legacy_rejection(tmp_path, monkeypatch):
    from historical.qmt_kline.delivery.delivery_v2 import validate_delivery_v3
    from .test_clickhouse_daily_adapter import build_run
    from .test_delivery_v2 import FakeParquetBackend, reseal_manifest

    delivery = build_run(tmp_path, "cli-local")
    # Simulate the runtime gate only; the entire v3 validator runs on the fixture.
    monkeypatch.setattr(cli, "sys", SimpleNamespace(version_info=(3, 12), version="3.12-test"))
    monkeypatch.setattr(cli, "validate_delivery_v3",
                        lambda path: validate_delivery_v3(path, backend=FakeParquetBackend()))
    env = {**_env(), "QMT_DAILY_CLICKHOUSE_LOCK_PATH": str(tmp_path / "writer.lock")}
    result = cli.inspect_local_delivery(delivery, env)
    assert result["delivery_schema_version"] == "qmt_daily_parquet_delivery_v3"
    assert result["schema_version"] == 3
    assert result["dependencies"] == {
        name: installed_version(name) for name in ("httpx", "pyarrow", "pandas")
    }
    assert result["expected_route_count"] == len(result["routes"]) == 18
    assert result["coverage"] == {
        "nonempty_symbol_count": 2, "empty_symbol_count": 0, "missing_symbol_count": 0,
    }
    assert "nonempty_symbols" not in json.dumps(result)
    assert not (tmp_path / "writer.lock").exists()
    for version in (1, 2):
        reseal_manifest(delivery, lambda value: value.update(
            contract=f"qmt_daily_parquet_delivery_v{version}",
            delivery_schema_version=f"qmt_daily_parquet_delivery_v{version}",
            schema_version=version,
        ))
        with pytest.raises(ValueError, match="version mismatch"):
            cli.inspect_local_delivery(delivery, env)


def test_cli_audit_is_read_only_and_conflict_preflight_fails(tmp_path):
    class AuditAdapter(StubAdapter):
        def audit(self, _path):
            return {"status": "PASS", "ack_state": "ACK_READY", "ack_eligible": True}

        def preflight(self, path):
            return {**super().preflight(path), "run_classification": "CONFLICT"}

    args = {"environ": _env(), "stdout": io.StringIO(), "stderr": io.StringIO(),
            "local_inspector": lambda *_: {}, "adapter_factory": AuditAdapter,
            "transport_factory": lambda *_: object(), "health_checker": lambda *_: {}}
    assert cli.main(["--delivery", str(tmp_path), "--audit"], **args) == 0
    assert cli.main(["--delivery", str(tmp_path), "--preflight"], **args) == 1


@pytest.mark.parametrize("mode", ["--precheck", "--dry-run", "--preflight", "--execute"])
def test_real_validator_errors_never_construct_network(tmp_path, monkeypatch, mode):
    from historical.qmt_kline.delivery.delivery_v2 import validate_delivery_v3
    from .test_clickhouse_daily_adapter import build_run
    from .test_delivery_v2 import FakeParquetBackend, reseal_manifest

    delivery = build_run(tmp_path, "cli-corrupt")
    reseal_manifest(delivery, lambda value: value["coverage"]["routes"][0].update(
        expected_symbol_count=999))
    monkeypatch.setattr(cli, "sys", SimpleNamespace(version_info=(3, 12), version="3.12-test"))
    monkeypatch.setattr(cli, "validate_delivery_v3",
                        lambda path: validate_delivery_v3(path, backend=FakeParquetBackend()))

    def reject_network(*_):
        pytest.fail("local validation failure attempted network")

    args = ["--delivery", str(delivery), mode]
    if mode == "--execute":
        args += ["--first-real-daily", "--confirm", APPROVAL,
                 "--approved-manifest-sha256", "a" * 64]
    assert cli.main(args, environ=_env(), stdout=io.StringIO(), stderr=io.StringIO(),
                    transport_factory=reject_network) == 1


@pytest.mark.parametrize("classification, latest, version, status, code, eligible", [
    ("NEW_RUN", None, 0, "PASS", 0, True),
    ("FAILED_RETRY", "FAILED", 4, "STOP", 1, False),
    ("ALREADY_PUBLISHED", "PUBLISHED", 5, "STOP", 1, False),
    ("CONFLICT", "LOADING", 3, "FAIL", 1, False),
])
def test_first_real_preflight_eligibility_and_complete_plan(
    tmp_path, classification, latest, version, status, code, eligible
):
    plans = []

    class ClassifiedAdapter(StubAdapter):
        def preflight(self, path):
            plan = {**super().preflight(path), "run_classification": classification,
                    "ledger_latest_state": latest, "current_state_version": version}
            plans.append(plan)
            return plan

        def execute(self, *_args, **_kwargs):
            pytest.fail("preflight must never execute")

    out = io.StringIO()
    result = cli.main(["--delivery", str(tmp_path), "--preflight"],
                      environ=_env(), stdout=out, stderr=io.StringIO(),
                      local_inspector=lambda *_: {}, health_checker=lambda *_: {},
                      transport_factory=lambda *_: object(), adapter_factory=ClassifiedAdapter)
    value = json.loads(out.getvalue())
    assert result == code
    assert value["status"] == status
    assert value["first_real_execute_eligible"] is eligible
    assert value["plan"] == plans[0]
    assert set(value["plan"]) >= {
        "run_classification", "ledger_latest_state", "current_state_version",
        "current_run_raw_rows", "universe_action", "raw_plan_totals", "routes",
    }


@pytest.mark.parametrize("classification", ["FAILED_RETRY", "ALREADY_PUBLISHED", "CONFLICT"])
def test_first_real_execute_rejects_every_non_new_run(tmp_path, classification):
    class ClassifiedAdapter(StubAdapter):
        def preflight(self, path):
            return {**super().preflight(path), "run_classification": classification}

        def execute(self, *_args, **_kwargs):
            pytest.fail("non-NEW_RUN must never execute")

    assert cli.main([
        "--delivery", str(tmp_path), "--execute", "--first-real-daily",
        "--confirm", APPROVAL, "--approved-manifest-sha256", "a" * 64,
    ], environ=_env(), stdout=io.StringIO(), stderr=io.StringIO(),
        local_inspector=lambda *_: {"manifest_sha256": "a" * 64,
                                   "universe": {"source": "sector", "acceptance_smoke": False}},
        health_checker=lambda *_: {}, transport_factory=lambda *_: object(),
        adapter_factory=ClassifiedAdapter) == 1


def test_pandas_is_declared_in_production_qmt_delivery_extra():
    pyproject = Path(__file__).resolve().parents[3] / "pyproject.toml"
    content = pyproject.read_text(encoding="utf-8")
    match = re.search(r"(?ms)^qmt-delivery\s*=\s*(\[.*?^\])", content)
    assert match is not None
    requirements = ast.literal_eval(match.group(1))
    assert "pandas==2.3.3" in requirements
