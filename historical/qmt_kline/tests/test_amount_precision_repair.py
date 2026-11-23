from collections import Counter
from datetime import date, datetime
from decimal import Decimal
import json

import pytest

from .test_current_state_adapter import CurrentFake
from .test_daily_import_contract import source_row, audit
from ..contracts.common import atomic_json, read_json, sha256_file
from ..contracts.daily_import_contract import RawRoute, map_qmt_row_to_raw, source_row_hash
from ..importer.amount_precision_audit import compare_row
from ..importer.amount_precision_repair import execute, serial, typed, corrected
from ..importer.clickhouse_daily_adapter import ClickHouseConfig, RAW_COLUMNS
from ..delivery.holdings_backfill_pipeline import validate_amount_repair


def content(rows):
    return Counter(json.dumps(serial(typed({k:r[k] for k in RAW_COLUMNS})),sort_keys=True) for r in rows)


class RepairFake(CurrentFake):
    def query_rows(self,sql,params):
        if 'FROM system.mutations' in sql:
            return []
        if sql.startswith('SELECT symbol, provider_symbol, exchange'):
            table=sql.split(' FROM ')[1].split()[0]
            rows=self.rows(table)
            if ' WHERE symbol=' in sql:
                rows=[r for r in rows if r['symbol']==params['symbol'] and
                      r['qmt_index']==params['idx'] and r['adjustment']==params['adj']]
            return [{k:r[k] for k in RAW_COLUMNS} for r in rows]
        if sql.startswith('WITH a AS'):
            parts=sql.split(' FROM ')
            left,right=parts[1].split()[0],parts[2].split()[0]
            return [{'differences':int(content(self.rows(left,params['part']))!=content(self.rows(right,params['part'])))}]
        return super().query_rows(sql,params)


def setup_repair(tmp_path,monkeypatch):
    fake=RepairFake()
    live='qmt_history_dev.qmt_kline_1d_raw'
    desired=[]
    findings=[]
    for i in range(11):
        for adj in ('none','qfq','hfq'):
            symbol='600%03d.SH'%i
            src=source_row(qmt_symbol=symbol,qmt_index='20260828',stime='20260828',
                time='1787846400000',amount='144502732.00000003')
            row=map_qmt_row_to_raw(src,RawRoute('1d',adj,date(2026,8,28)),audit(run_id='run_'+str(i)))
            old=dict(row,amount=Decimal('144502732'),schema_version=1)
            old['source_row_hash']=source_row_hash(old)
            fake.raw_rows.append(dict(old,__table=live))
            desired.append(row)
            findings.append(dict(compare_row(row,old),run_id=row['run_id'],date='20260828',
                period='1d',symbol=symbol,adjustment=adj,qmt_index='20260828'))
    # Same-day outsider must survive exactly, including its source/version.
    outsider=dict(desired[0],symbol='600999.SH',provider_symbol='600999.SH')
    outsider['source_row_hash']=source_row_hash(outsider)
    fake.raw_rows.append(dict(outsider,__table=live))
    def inspect(*args,**kwargs):
        differences=[]
        for new in desired:
            actual=next(r for r in fake.rows(live) if r['symbol']==new['symbol'] and r['adjustment']==new['adjustment'])
            if not compare_row(new,actual)['amount_matches']:
                differences.append(next(f for f in findings if f['symbol']==new['symbol'] and f['adjustment']==new['adjustment']))
        return dict(verified_runs=71,checked_rows=67734,affected_runs=11 if differences else 0,
                    difference_count=len(differences),differences=differences)
    monkeypatch.setattr('historical.qmt_kline.importer.amount_precision_repair.inspect',inspect)
    state=tmp_path/'state.json'
    atomic_json(state,{'verified':{'run_'+str(i):{'receipt_sha256':str(i)} for i in range(11)}})
    control=tmp_path/'control.json'
    atomic_json(control,{'test':'control'})
    config=ClickHouseConfig(single_writer_lock_path=tmp_path/'daily.lock')
    return fake,config,state,control,tmp_path/'repair.json',desired,outsider


def test_targeted_partition_repair_preserves_other_rows_receipts_and_replay(tmp_path,monkeypatch):
    fake,config,state,control,journal,desired,outsider=setup_repair(tmp_path,monkeypatch)
    old_state=read_json(state)
    result=execute(config,fake,state,control,tmp_path,journal)
    assert result['status']=='AMOUNT_REPAIR_COMPLETE'
    current=fake.rows('qmt_history_dev.qmt_kline_1d_raw')
    assert len(current)==34
    assert all(r['revision']==2 for r in current if r['symbol']!='600999.SH')
    assert content([r for r in current if r['symbol']=='600999.SH'])==content([outsider])
    assert read_json(state)['verified']==old_state['verified']
    validate_amount_repair(read_json(state),sha256_file(control))
    assert execute(config,fake,state,control,tmp_path,journal)['status']=='AMOUNT_REPAIR_COMPLETE'
    assert fake.replace_count==1


def test_lost_replace_response_resumes_without_duplicate_revision(tmp_path,monkeypatch):
    fake,config,state,control,journal,*_=setup_repair(tmp_path,monkeypatch)
    fake.fail_replace=1
    with pytest.raises(RuntimeError,match='lost replace'):
        execute(config,fake,state,control,tmp_path,journal)
    assert 'amount_contract' not in read_json(state)
    assert execute(config,fake,state,control,tmp_path,journal)['status']=='AMOUNT_REPAIR_COMPLETE'
    assert fake.replace_count==1


def test_drift_after_interruption_is_not_overwritten(tmp_path,monkeypatch):
    fake,config,state,control,journal,*_=setup_repair(tmp_path,monkeypatch)
    fake.fail_replace=1
    with pytest.raises(RuntimeError):
        execute(config,fake,state,control,tmp_path,journal)
    for row in fake.raw_rows:
        if row['__table']=='qmt_history_dev.qmt_kline_1d_raw' and row['symbol']=='600999.SH':
            row['amount']=Decimal(999)
    with pytest.raises(ValueError,match='live partition changed'):
        execute(config,fake,state,control,tmp_path,journal)
    assert fake.replace_count==1
    assert 'amount_contract' not in read_json(state)


def test_wrong_provenance_prevents_correction(tmp_path,monkeypatch):
    fake,config,state,control,journal,desired,_=setup_repair(tmp_path,monkeypatch)
    old=fake.rows('qmt_history_dev.qmt_kline_1d_raw')[0]
    finding=dict(compare_row(desired[0],old),run_id=old['run_id'],period='1d',
        symbol=old['symbol'],qmt_index=old['qmt_index'],adjustment=old['adjustment'])
    finding['same_manifest']=False
    with pytest.raises(ValueError,match='scope/content/provenance'):
        corrected(old,finding)


def test_tampered_repair_proof_blocks_resume(tmp_path,monkeypatch):
    fake,config,state,control,journal,*_=setup_repair(tmp_path,monkeypatch)
    execute(config,fake,state,control,tmp_path,journal)
    journal.write_bytes(journal.read_bytes()+b' ')
    with pytest.raises(ValueError,match='evidence changed'):
        validate_amount_repair(read_json(state),sha256_file(control))


@pytest.mark.parametrize('corrupt',[False,True])
def test_clickhouse_decimal_text_scale_is_not_a_value_difference(tmp_path,monkeypatch,corrupt):
    fake,config,state,control,journal,*_=setup_repair(tmp_path,monkeypatch)
    original=fake.query_rows
    def query(sql,params):
        rows=original(sql,params)
        if sql.startswith('SELECT symbol, provider_symbol, exchange') and '_delta_' in sql:
            for row in rows:
                for key in ('amount','open','high','low','close','pre_close','settlement_price'):
                    row[key]=Decimal(format(Decimal(str(row[key])),'.16f').rstrip('0').rstrip('.'))
            if corrupt:
                rows[0]['amount']+=Decimal('0.000001')
        return rows
    fake.query_rows=query
    if corrupt:
        with pytest.raises(ValueError,match='delta no longer matches'):
            execute(config,fake,state,control,tmp_path,journal)
        assert fake.replace_count==0
    else:
        assert execute(config,fake,state,control,tmp_path,journal)['status']=='AMOUNT_REPAIR_COMPLETE'


def test_prepared_journal_from_old_comparison_resumes_in_place(tmp_path,monkeypatch):
    from ..importer import amount_precision_repair as repair
    fake,config,state,control,journal,*_=setup_repair(tmp_path,monkeypatch)
    exact=repair.exact_rows
    original=fake.query_rows
    def query(sql,params):
        rows=original(sql,params)
        if sql.startswith('SELECT symbol, provider_symbol, exchange') and '_delta_' in sql:
            for row in rows:
                row['amount']=Decimal(str(row['amount']).rstrip('0').rstrip('.'))
        return rows
    fake.query_rows=query
    monkeypatch.setattr(repair,'exact_rows',lambda rows:Counter(json.dumps(serial(typed(r)),sort_keys=True) for r in rows))
    with pytest.raises(ValueError,match='delta no longer matches'):
        execute(config,fake,state,control,tmp_path,journal)
    assert fake.replace_count==0
    assert read_json(journal)['payload']['status']=='PREPARED'
    tables=dict(fake.definitions)
    monkeypatch.setattr(repair,'exact_rows',exact)
    assert execute(config,fake,state,control,tmp_path,journal)['status']=='AMOUNT_REPAIR_COMPLETE'
    assert fake.definitions==tables
