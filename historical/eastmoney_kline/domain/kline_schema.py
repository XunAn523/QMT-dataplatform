"""Source-neutral ClickHouse K-line DDL draft.

The draft is based on the 24/24 Eastmoney capability matrix and the three
archived closed-day one-minute responses. Server execution still requires a
ClickHouse-version and storage-policy validation.
"""

from __future__ import annotations

DATABASE = "m1_eastmoney"
STORAGE_POLICY = "history_cold"

PERIODS = (
    ("1m", "1m"),
    ("5m", "5m"),
    ("15m", "15m"),
    ("30m", "30m"),
    ("60m", "60m"),
    ("1d", "1d"),
    ("1w", "1w"),
    ("1M", "1mo"),
)
ADJUSTMENTS = ("none", "qfq", "hfq")

COLUMNS = (
    ("source", "LowCardinality(String)"),
    ("source_dataset_id", "LowCardinality(String)"),
    ("asset_class", "LowCardinality(String)"),
    ("exchange", "LowCardinality(String)"),
    ("symbol", "String"),
    ("provider_security_id", "String"),
    ("bar_period", "LowCardinality(String)"),
    ("interval_minutes", "Nullable(UInt16)"),
    ("adjustment", "LowCardinality(String)"),
    ("trade_date", "Date"),
    ("bar_start", "DateTime64(3, 'Asia/Shanghai')"),
    ("provider_bar_time", "String"),
    ("open", "Decimal(24, 8)"),
    ("high", "Decimal(24, 8)"),
    ("low", "Decimal(24, 8)"),
    ("close", "Decimal(24, 8)"),
    ("volume", "Decimal(38, 6)"),
    ("amount", "Decimal(38, 6)"),
    ("amplitude_pct", "Nullable(Decimal(20, 8))"),
    ("change_pct", "Nullable(Decimal(20, 8))"),
    ("change_amount", "Nullable(Decimal(24, 8))"),
    ("turnover_pct", "Nullable(Decimal(20, 8))"),
    ("pre_close", "Nullable(Decimal(24, 8))"),
    ("volume_unit", "LowCardinality(String)"),
    ("amount_unit", "LowCardinality(String)"),
    ("is_final", "UInt8"),
    ("quality_status", "LowCardinality(String)"),
    ("source_endpoint", "String"),
    ("source_fields_version", "LowCardinality(String)"),
    ("source_row_hash", "FixedString(64)"),
    ("manifest_id", "String"),
    ("source_fetched_at", "DateTime64(3, 'UTC')"),
    ("ingested_at", "DateTime64(3, 'UTC')"),
    ("revision", "UInt64"),
)


def table_names() -> tuple[str, ...]:
    return tuple(
        f"stock_kline_{table_period}_{adjustment}"
        for _contract_period, table_period in PERIODS
        for adjustment in ADJUSTMENTS
    )


def render_migration() -> str:
    statements = [
        "-- DRAFT: based on the 24/24 capability matrix; validate server version and storage policy before execution.",
        f"CREATE DATABASE IF NOT EXISTS {DATABASE};",
    ]
    column_sql = ",\n".join(f"    `{name}` {data_type}" for name, data_type in COLUMNS)
    for table in table_names():
        qualified = f"{DATABASE}.{table}"
        statements.append(
            f"""CREATE TABLE IF NOT EXISTS {qualified}
(
{column_sql}
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = '{STORAGE_POLICY}';"""
        )
        statements.append(
            f"CREATE VIEW IF NOT EXISTS {qualified}_current AS\n"
            f"SELECT * FROM {qualified} FINAL;"
        )
    return "\n\n".join(statements) + "\n"
