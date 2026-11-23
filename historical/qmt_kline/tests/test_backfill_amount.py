from datetime import date
from decimal import Decimal
import pytest
from .test_daily_import_contract import source_row, audit
from ..contracts.daily_import_contract import map_qmt_row_to_raw, source_row_hash, canonical_source_row_bytes

@pytest.mark.parametrize('value', [179747150.64000002, 144502732.00000003, '0.0000000000000001', '1000000000000'])
def test_wide_amount_is_exact_and_versioned(value):
    row = map_qmt_row_to_raw(source_row(amount=value), RawRoute(), audit())
    assert row['amount'] == Decimal(str(value))
    assert row['schema_version'] == 2
    assert b'qmt_daily_source_row_v2' in canonical_source_row_bytes(row)
    assert source_row_hash(row) == row['source_row_hash']

def RawRoute():
    from ..contracts.daily_import_contract import RawRoute as Route
    return Route('1m','none',date(2026,8,28))

@pytest.mark.parametrize('value', ['1.00000000000000001', '10000000000000000000000', 'NaN'])
def test_no_rounding_outside_new_capacity(value):
    with pytest.raises(ValueError):
        map_qmt_row_to_raw(source_row(amount=value), RawRoute(), audit())

def test_old_hash_remains_stable_with_wider_trailing_zeros():
    a = map_qmt_row_to_raw(source_row(amount='123.450000'),RawRoute(),audit())
    b = map_qmt_row_to_raw(source_row(amount='123.4500000000000000'),RawRoute(),audit())
    assert a['schema_version'] == b['schema_version'] == 1
    assert a['source_row_hash'] == b['source_row_hash']
    a['schema_version'] = 99
    with pytest.raises(ValueError,match='schema_version'):
        source_row_hash(a)


def test_current_adapter_refuses_old_amount_type(tmp_path):
    from .test_backfill_current_state_adapter import service
    from ..importer.clickhouse_daily_adapter import ReconcileError
    adapter, fake, _ = service(tmp_path)
    original = fake.query_rows
    def query(sql,params):
        rows = original(sql,params)
        if 'qmt:amount-schema' in sql:
            for row in rows:
                row['type']='Decimal(18, 6)'
        return rows
    fake.query_rows=query
    with pytest.raises(ReconcileError,match='migration required'):
        adapter._schema_gate()
