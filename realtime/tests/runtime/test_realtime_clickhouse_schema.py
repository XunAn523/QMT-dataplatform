import pytest

from realtime.intraday_quote_bars.clickhouse_schema import (
    RealtimeSchemaError, database_statements, validate_database,
)


def test_only_dedicated_production_or_unique_test_database_is_accepted():
    validate_database('data_platform_realtime')
    validate_database('data_platform_realtime_it_' + 'a' * 32)
    for invalid in ('hku_data', 'hku_base', 'data_platform_realtime; DROP DATABASE hku_data',
                    'data_platform_realtime_other', 'data_platform_realtime_it_123'):
        with pytest.raises(RealtimeSchemaError):
            validate_database(invalid)


def test_schema_is_explicitly_separate_and_exceptions_have_own_tables():
    database, tables = database_statements('data_platform_realtime')
    assert database == 'CREATE DATABASE data_platform_realtime'
    assert len(tables) == 3
    assert 'data_platform_realtime.l1_bars' in tables[0]
    assert 'data_platform_realtime.l1_exceptions' in tables[1]
    assert 'data_platform_realtime.l2_exceptions' in tables[2]
    assert all('hku_data' not in sql and 'hku_base' not in sql for sql in tables)
    assert 'Decimal256(18)' in tables[0]
    assert 'PARTITION BY trading_date' in tables[0]
    assert 'content_sha256' in tables[0]
    assert all('incident_state' in sql and 'content_sha256' in sql for sql in tables[1:])
