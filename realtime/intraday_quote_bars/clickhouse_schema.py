"""Explicit candidate ClickHouse DDL for isolated realtime data only.

Generating these statements does not create objects, grant access or establish
writer ownership. Consumers must detect same-revision/different-hash conflicts;
ReplacingMergeTree does not enforce primary-key uniqueness.
"""
import re


class RealtimeSchemaError(ValueError):
    pass


def validate_database(database: str) -> None:
    if (not isinstance(database, str)
            or not re.fullmatch(r'data_platform_realtime(?:_it_[0-9a-f]{32})?', database)):
        raise RealtimeSchemaError('database must be the dedicated realtime or isolated test namespace')


def database_statements(database: str) -> tuple[str, tuple[str, ...]]:
    validate_database(database)
    create_database = f'CREATE DATABASE {database}'
    bars = f'''CREATE TABLE {database}.l1_bars
    (
        trading_date Date,
        market FixedString(2),
        code FixedString(6),
        symbol String,
        period_minutes UInt16,
        label_ns UInt64,
        source_session_id String,
        generation UInt64,
        revision UInt64,
        open Decimal256(18),
        high Decimal256(18),
        low Decimal256(18),
        close Decimal256(18),
        amount Nullable(Decimal256(18)),
        volume Nullable(Decimal256(18)),
        quality LowCardinality(String),
        unit_contract String,
        source LowCardinality(String),
        quality_scope String,
        child_labels Array(UInt64),
        child_revisions Array(UInt64),
        content_sha256 FixedString(64),
        written_at_utc_ns UInt64
    ) ENGINE = ReplacingMergeTree
      PARTITION BY trading_date
      ORDER BY (trading_date, symbol, period_minutes, label_ns, source_session_id,
                generation, revision, content_sha256)'''
    def exceptions(name: str) -> str:
        return f'''CREATE TABLE {database}.{name}
        (
            incident_id String,
            trading_date Date,
            recorded_at_utc_ns UInt64,
            incident_state LowCardinality(String),
            symbol String,
            code LowCardinality(String),
            details String,
            reviewed UInt8,
            reviewer String,
            reviewed_at_utc_ns Nullable(UInt64),
            content_sha256 FixedString(64)
        ) ENGINE = ReplacingMergeTree
          ORDER BY (trading_date, incident_id, incident_state, content_sha256)'''
    return create_database, (bars, exceptions('l1_exceptions'), exceptions('l2_exceptions'))
