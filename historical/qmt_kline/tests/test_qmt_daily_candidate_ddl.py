from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).parents[3]
SQL_PATH = ROOT / "historical/qmt_kline/migrations/clickhouse/20260829_qmt_daily_candidate.sql"
DOC_PATH = ROOT / "docs/historical/qmt_kline/20260829_QMT_DAILY_ClickHouse候选DDL.md"
DATABASE = "qmt_history_dev"
PERIODS = ("1m", "5m", "15m", "30m", "1h", "1d")
PHYSICAL_TABLES = {
    *(f"qmt_kline_{period}_raw" for period in PERIODS),
    "qmt_ingest_runs",
    "qmt_universe_snapshot",
}


def _table_block(table: str) -> tuple[tuple[tuple[str, str], ...], str, str, str]:
    sql = SQL_PATH.read_text(encoding="utf-8")
    match = re.search(
        rf"CREATE TABLE {DATABASE}\.{table}\n"
        r"\(\n(.*?)\n\)\nENGINE = MergeTree\n"
        r"PARTITION BY ([^\n]+)\n"
        r"PRIMARY KEY \(([^\n]+)\)\n"
        r"ORDER BY \(([^\n]+)\)\n"
        r"SETTINGS disk = 'cold_hdd';",
        sql,
        re.DOTALL,
    )
    assert match is not None, table
    columns = tuple(
        (column.group(1), column.group(2).removesuffix(","))
        for column in re.finditer(r"^    `([^`]+)` (.+)$", match.group(1), re.MULTILINE)
    )
    return columns, match.group(2), match.group(3), match.group(4)


def _raw_blocks() -> dict[str, tuple[tuple[tuple[str, str], ...], str, str, str]]:
    blocks = {}
    for period in PERIODS:
        blocks[period] = _table_block(f"qmt_kline_{period}_raw")
    return blocks


def test_six_raw_tables_have_identical_complete_schema_and_expected_partitions():
    blocks = _raw_blocks()
    expected = blocks["1m"][0]
    assert len(expected) == 33
    assert all(blocks[period][0] == expected for period in PERIODS)
    assert all(blocks[period][1] == "toYYYYMM(trade_date)" for period in PERIODS[:-1])
    assert blocks["1d"][1] == "toYear(trade_date)"
    assert all(blocks[period][2] == "symbol, adjustment, bar_time" for period in PERIODS)
    assert all(
        blocks[period][3] == "symbol, adjustment, bar_time, revision, run_id"
        for period in PERIODS
    )


def test_candidate_sql_has_exact_object_scope_and_no_premature_optimizations():
    sql = SQL_PATH.read_text(encoding="utf-8")
    assert re.findall(r"^CREATE DATABASE (.+);$", sql, re.MULTILINE) == [
        "IF NOT EXISTS qmt_history_dev"
    ]
    assert set(
        re.findall(rf"^CREATE TABLE {DATABASE}\.([^\s(]+)", sql, re.MULTILINE)
    ) == PHYSICAL_TABLES
    assert len(re.findall(r"^CREATE TABLE ", sql, re.MULTILINE)) == 8
    assert sql.count("SETTINGS disk = 'cold_hdd';") == 8
    assert "storage_policy" not in sql and "history_cold" not in sql
    assert not re.search(
        r"^\s*(CREATE VIEW|INSERT|ALTER|DROP|OPTIMIZE|SYSTEM)\b",
        sql,
        re.MULTILINE | re.IGNORECASE,
    )
    assert not re.search(r"<(?:db|period)>", sql)
    assert "qmt_kline_1w" not in sql and "qmt_kline_1M" not in sql
    assert not re.search(
        r"ENGINE = ReplacingMergeTree|^\s*PROJECTION\b|"
        r"index_granularity\s*=|^\s*INDEX\b|\bCODEC\(",
        sql,
        re.MULTILINE,
    )
    assert "`route_metrics` String" in sql


def test_ledger_and_universe_snapshot_have_reviewed_keys_and_partitions():
    ledger = _table_block("qmt_ingest_runs")
    assert ledger[1:] == (
        "toYYYYMM(target_date)",
        "run_id",
        "run_id, state_version, recorded_at",
    )

    universe = _table_block("qmt_universe_snapshot")
    assert universe[1:] == (
        "toYear(effective_date)",
        "universe_snapshot_id, symbol",
        "universe_snapshot_id, symbol, effective_date",
    )


def test_candidate_document_records_evidence_pending_items_and_loader_conflicts():
    document = DOC_PATH.read_text(encoding="utf-8")
    required = (
        "已人工CREATE并验证的开发基线",
        "DEVELOPMENT_BASELINE_CREATED_AND_VERIFIED = YES",
        "生产数据库名和生产表名仍未冻结",
        "development/benchmark baseline",
        "1m=241",
        "5,291,838",
        "Decimal(38,16)",
        "PRECISION_POLICY_PENDING",
        "历史曾出现PUBLISHED",
        "coverage validation正式分母",
        "最新状态为PUBLISHED",
        "volume_unit='lot'",
        "amount_unit='CNY'",
        "不生成 `1w/1M` DDL",
        "index_granularity=8192",
        "current View仍未创建",
        "本轮代理未连接ClickHouse或SSH",
    )
    assert all(text in document for text in required)
