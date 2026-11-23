from __future__ import annotations

import json

import pytest

from historical.qmt_kline.contracts.daily_import_contract import (
    aggregate_run_coverage,
    derive_universe_member,
    derive_universe_members,
    make_route_coverage,
)


UNIVERSE = ["000001.SZ", "600000.SH", "920000.BJ"]


def test_universe_member_mapping_is_contract_derived() -> None:
    sources = ["沪深A股", "京市A股"]
    assert derive_universe_member("600000.SH", "sector", sources) == {
        "symbol": "600000.SH", "exchange": "SH",
        "source_sector": "沪深A股", "is_active": 1,
    }
    assert derive_universe_member("000001.SZ", "sector", sources)["source_sector"] == "沪深A股"
    assert derive_universe_member("920000.BJ", "sector", sources)["source_sector"] == "京市A股"
    with pytest.raises(ValueError, match="source mode"):
        derive_universe_member("600000.SH", "manual", sources)
    with pytest.raises(ValueError, match="sector evidence"):
        derive_universe_member("600000.SH", "sector", ["沪深A股"])
    with pytest.raises(ValueError, match="symbol"):
        derive_universe_member("600000.XY", "sector", sources)
    with pytest.raises(ValueError, match="count mismatch"):
        derive_universe_members(
            ["600000.SH"], "sector",
            [{"name": "沪深A股", "count": 0}, {"name": "京市A股", "count": 0}],
        )


def test_route_coverage_and_run_priority_are_deterministic() -> None:
    all_nonempty = make_route_coverage(
        "1m", "none", UNIVERSE, UNIVERSE, [], [], row_count=3
    )
    one_empty = make_route_coverage(
        "5m", "none", UNIVERSE, UNIVERSE[:2], ["920000.BJ"], [], row_count=2
    )
    one_missing = make_route_coverage(
        "15m", "none", UNIVERSE, ["600000.SH"], ["920000.BJ"],
        ["000001.SZ"], row_count=1,
    )
    assert (one_empty["nonempty_symbol_count"], one_empty["empty_symbol_count"],
            one_empty["missing_symbol_count"]) == (2, 1, 0)
    run = aggregate_run_coverage(UNIVERSE, [all_nonempty, one_empty, one_missing])
    assert run["nonempty_symbols"] == ["600000.SH"]
    assert run["empty_symbols"] == ["920000.BJ"]
    assert run["missing_symbols"] == ["000001.SZ"]
    metrics = json.loads(run["route_metrics"])
    assert metrics["contract"] == "qmt_daily_route_metrics_v1"


@pytest.mark.parametrize(
    ("actual", "empty", "missing", "message"),
    [
        (["600000.SH"], ["000001.SZ"], ["000001.SZ"], "disjoint"),
        (["600000.SH"], ["999999.SH"], [], "outside universe"),
        (["600000.SH"], ["000001.SZ", "000001.SZ"], [], "sorted and unique"),
        (["600000.SH", "920000.BJ"], ["920000.BJ"], [], "Parquet symbol set"),
        (["600000.SH"], [], [], "Parquet symbol set"),
    ],
)
def test_route_coverage_rejects_conflicts(
    actual, empty, missing, message
) -> None:
    with pytest.raises(ValueError, match=message):
        make_route_coverage(
            "1m", "none", UNIVERSE, actual, empty, missing, row_count=len(actual)
        )
