from dataclasses import replace

import pytest

from ..importer.amount_precision_migration import run, OLD, NEW
from ..importer.amount_precision_migration import compatibility_probe
from ..importer.clickhouse_daily_adapter import ClickHouseConfig, RAW_TABLES


class Database:
    def __init__(self):
        self.types = dict.fromkeys(RAW_TABLES.values(), OLD)
        self.calls = []
        self.drift = False

    def query_rows(self, sql, params):
        self.calls.append(sql)
        if 'SELECT name, engine' in sql:
            return [dict(name=n,engine='MergeTree',comment='qmt_current_state_v1',
                partition_key='trade_date',sorting_key='symbol, adjustment, bar_time',
                primary_key='symbol, adjustment, bar_time') for n in self.types]
        if 'SELECT table, type' in sql:
            return [dict(table=n,type=t) for n,t in self.types.items()]
        if 'system.tables WHERE engine' in sql or 'system.mutations' in sql:
            return []
        if sql.startswith('EXISTS TABLE'):
            return [{'result':0}]
        if sql.startswith('WITH a AS'):
            return [{'differences':int(self.drift)}]
        if sql.startswith('ALTER TABLE'):
            self.types[sql.split()[2].split('.')[1]] = NEW
        if 'SELECT type FROM system.columns' in sql:
            return [{'type':self.types[params['table']]}]
        return []


def test_migration_preserves_backups_and_resume_skips_verified(tmp_path, monkeypatch):
    monkeypatch.setattr('historical.qmt_kline.importer.amount_precision_migration.compatibility_probe',lambda t:None)
    db = Database()
    config = replace(ClickHouseConfig(),single_writer_lock_path=tmp_path/'daily.lock')
    state = tmp_path/'migration.json'
    assert run(config,db,state)['status']=='MIGRATION_PREFLIGHT_PASS'
    assert not any(s.startswith(('CREATE','ALTER','INSERT','DROP')) for s in db.calls)
    assert run(config,db,state,execute=True)['status']=='SCHEMA_WIDENED_BACKFILL_REMAINS_PAUSED'
    assert sum(s.startswith('ALTER TABLE') for s in db.calls)==6
    assert sum(s.startswith('CREATE TABLE') for s in db.calls)==6
    assert not any(s.startswith('DROP') for s in db.calls)
    run(config,db,state,execute=True)
    assert sum(s.startswith('ALTER TABLE') for s in db.calls)==6


def test_pending_publication_or_value_difference_blocks_alter(tmp_path, monkeypatch):
    monkeypatch.setattr('historical.qmt_kline.importer.amount_precision_migration.compatibility_probe',lambda t:None)
    db = Database()
    config = replace(ClickHouseConfig(),single_writer_lock_path=tmp_path/'daily.lock')
    journal = config.single_writer_lock_path.with_suffix('.current-publication.json')
    journal.write_text('{}')
    with pytest.raises(ValueError,match='unfinished'):
        run(config,db,tmp_path/'migration.json',execute=True)
    assert not db.calls
    journal.unlink()
    db.drift=True
    with pytest.raises(ValueError,match='exact value'):
        run(config,db,tmp_path/'migration.json',execute=True)
    assert not any(s.startswith('ALTER') for s in db.calls)


def test_compatibility_probe_checks_exact_decimal_and_drops_only_own_table():
    from decimal import Decimal
    class Probe:
        def __init__(self):
            self.calls=[]
        def query_rows(self,sql,params):
            self.calls.append(sql)
            if 'SELECT id, toString' in sql:
                return [dict(id=i+1,amount=v) for i,v in enumerate([
                    '999999999999.9999990000000000','0.0000010000000000',
                    '144502732.0000000300000000','179747150.6400000200000000',
                    '123.4500000000000000'])]
            return []
        def insert_rows(self,table,columns,rows,settings):
            assert all(isinstance(r['amount'],Decimal) for r in rows)
    db=Probe()
    compatibility_probe(db)
    created=db.calls[0].split()[2]
    assert created.startswith('qmt_history_dev.qmt_amount_type_probe_')
    assert db.calls[-1]=='DROP TABLE '+created
