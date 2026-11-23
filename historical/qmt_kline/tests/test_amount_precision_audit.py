from datetime import date
from decimal import Decimal
from .test_daily_import_contract import source_row, audit
from ..contracts.daily_import_contract import map_qmt_row_to_raw, RawRoute, source_row_hash
from ..importer.amount_precision_audit import compare_row


def test_amount_only_change_is_distinguished_from_price_change_and_bad_hash():
    desired=map_qmt_row_to_raw(source_row(amount=144502732.00000003),
                              RawRoute('1m','none',date(2026,8,28)),audit())
    actual=dict(desired,amount=Decimal('144502732.000000'),schema_version=1)
    actual['source_row_hash']=source_row_hash(actual)
    result=compare_row(desired,actual)
    assert not result['amount_matches']
    assert result['other_content_matches'] and result['current_hash_valid']
    actual['open']=Decimal('67')
    result=compare_row(desired,actual)
    assert not result['other_content_matches'] and not result['current_hash_valid']


def test_exact_current_row_matches_without_rounding():
    desired=map_qmt_row_to_raw(source_row(amount=179747150.64000002),
                              RawRoute('1m','none',date(2026,8,28)),audit())
    result=compare_row(desired,dict(desired))
    assert result['amount_matches'] and result['current_hash_valid'] and result['other_content_matches']


def test_readonly_audit_real_parquet_and_verified_receipt(tmp_path):
    from pathlib import Path
    from .test_backfill_pipeline import setup, ScopedFake
    from .test_current_state_adapter import live_rows
    from ..importer.linux_backfill_import_cli import run_one
    from ..importer.backfill_current_state_adapter import BackfillScope
    from ..importer.amount_precision_audit import inspect
    from ..importer.daily_clickhouse_import_cli import config_from_environment
    from ..contracts.common import atomic_json, sha256_file
    ready, env=setup(tmp_path)
    fake=ScopedFake()
    receipt=run_one(ready,BackfillScope('20260828',('600584.SH',)),env,execute=True,
        receipt_root=tmp_path/'receipts',transport_factory=lambda _:fake,health=lambda *_:None)
    control=tmp_path/'control.json'
    atomic_json(control,{'deliveries':[{'run_id':ready.name,'date':'20260828','symbol':'600584.SH',
        'manifest_sha256':sha256_file(ready/'manifest.json')}]})
    state=tmp_path/'state.json'
    atomic_json(state,{'control_sha256':sha256_file(control),'verified':{ready.name:{
        'receipt_path':receipt['receipt_path'],'receipt_sha256':receipt['receipt_sha256']}}})
    original=fake.query_rows
    def query(sql,params):
        if sql.startswith('SELECT symbol, provider_symbol, exchange'):
            table=sql.split(' FROM ')[1].split()[0]
            return [dict(r) for r in live_rows(fake) if r['__table']==table and
                    r['adjustment']==params['adjustment'] and r['symbol']==params['symbol']]
        return original(sql,params)
    fake.query_rows=query
    before=sha256_file(state)
    result=inspect(config_from_environment(env),fake,state,control,ready.parent)
    assert result['checked_rows']==954 and result['difference_count']==0
    assert before==sha256_file(state)
