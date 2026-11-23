from __future__ import annotations

from pathlib import Path

from historical.eastmoney_kline.domain.kline_schema import COLUMNS, render_migration, table_names


def test_historical_root_is_grouped_by_project() -> None:
    root = Path(__file__).resolve().parents[2]
    directories = {
        child.name for child in root.iterdir()
        if child.is_dir() and child.name != "__pycache__"
    }
    assert directories == {"eastmoney_kline", "emt_quote", "qmt_kline"}
    assert not (root / ".env").exists()


def test_schema_has_24_unique_source_neutral_tables() -> None:
    names = table_names()

    assert len(names) == 24
    assert len(set(names)) == 24
    assert "stock_kline_1m_none" in names
    assert "stock_kline_1mo_hfq" in names


def test_schema_preserves_source_without_using_it_as_current_row_key() -> None:
    columns = dict(COLUMNS)
    sql = render_migration()

    assert columns["source"] == "LowCardinality(String)"
    assert columns["revision"] == "UInt64"
    assert sql.count("ORDER BY (exchange, symbol, bar_start)") == 24
    assert "ORDER BY (exchange, symbol, bar_start, source" not in sql


def test_migration_is_idempotent_and_exposes_one_current_row_view_per_table() -> None:
    sql = render_migration()

    assert sql.count("CREATE TABLE IF NOT EXISTS") == 24
    assert sql.count("CREATE VIEW IF NOT EXISTS") == 24
    assert sql.count("ReplacingMergeTree(revision)") == 24
    assert sql.count(" FINAL;") == 24
    assert "DRAFT: based on the 24/24 capability matrix" in sql


def test_checked_in_migration_matches_renderer() -> None:
    migration = (
        Path(__file__).parents[1]
        / "migrations"
        / "clickhouse"
        / "20260821_m1_eastmoney_kline_draft.sql"
    )

    assert migration.read_text(encoding="utf-8") == render_migration()
