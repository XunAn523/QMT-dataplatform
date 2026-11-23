"""Offline safety contract for the one-day 2026-10-26 observer."""
from datetime import datetime
import json

import pytest

from scripts.verify import monitor_acceptance_window as m


def profile():
    return {
        "schema": "acceptance_g00.v1",
        "trade_date": "2026-10-26",
        "plan": "full-day",
        "approval_reference": "user-20261024-full-day-read-only-acceptance",
        "timezone": "Asia/Shanghai",
        "symbol": m.SYMBOL,
        "start": "2026-10-26T09:15:00+08:00",
        "end": "2026-10-26T15:30:00+08:00",
        "limits": {
            "max_connections": 4,
            "max_bytes": 4 * 1024**3,
            "min_free_bytes": 5 * 1024**3,
            "max_wall_seconds": 22500,
        },
        "forecast_persisted_bytes_per_second": 60_000,
        "forecast_evidence": "2026-10-20 afternoon bounded capture",
    }


def validate(tmp_path, doc, now="2026-10-26T08:45:00+08:00"):
    path = tmp_path / "profile.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return m.validate_profile(
        path, "2026-10-26", "full-day",
        now=datetime.fromisoformat(now).timestamp(),
    )


def test_full_day_allows_bounded_preflight_and_exact_window(tmp_path):
    assert validate(tmp_path, profile())["plan"] == "full-day"
    with pytest.raises(m.BudgetStop, match="outside_approved_window"):
        validate(tmp_path, profile(), "2026-10-26T08:44:59+08:00")


@pytest.mark.parametrize(
    "start,end,wall",
    [
        ("09:14:59", "15:30:00", 22500),
        ("09:15:00", "15:30:01", 22500),
        ("09:15:00", "15:30:00", 22501),
    ],
)
def test_full_day_refuses_scope_extension(tmp_path, start, end, wall):
    doc = profile()
    doc["start"] = f"2026-10-26T{start}+08:00"
    doc["end"] = f"2026-10-26T{end}+08:00"
    doc["limits"]["max_wall_seconds"] = wall
    with pytest.raises(m.BudgetStop, match="full_day_scope"):
        validate(tmp_path, doc, "2026-10-26T09:15:00+08:00")


def test_full_day_capacity_forecast_remains_inside_four_gib(tmp_path):
    doc = profile()
    doc["forecast_persisted_bytes_per_second"] = 200_000
    with pytest.raises(m.BudgetStop, match="capacity_forecast_exceeds_budget"):
        validate(tmp_path, doc)


def test_full_day_dry_run_is_zero_network(tmp_path, capsys):
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(m, "snapshot", lambda *_: (_ for _ in ()).throw(AssertionError()))
        assert m.main([
            "--date", "2026-10-26", "--plan", "full-day",
            "--output", str(tmp_path / "acceptance-full-day-20261026-r1"),
            "--helper", "unused", "--lock", "unused",
        ]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["start"] == datetime.fromisoformat("2026-10-26T09:15:00+08:00").timestamp()
    assert result["end"] == datetime.fromisoformat("2026-10-26T15:30:00+08:00").timestamp()
