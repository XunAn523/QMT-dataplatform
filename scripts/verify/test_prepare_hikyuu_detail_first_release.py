import copy
import gzip
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from prepare_hikyuu_detail_first_release import (inspect,schema,target_summary,read_target,
                                                SELECTED,HELD,COLUMNS,main)
from review_hikyuu_detail_mapping import canonical,sha


def fixture():
    expected={'timeline':[],'transdata':[]}
    symbols=[]
    evidence=[]
    for identity in SELECTED+HELD:
        kind=5 if identity in ('SH510300','SH511880')+HELD else (4 if identity=='SZ160105' else 1)
        symbols.append((identity[:2],identity[2:],kind))
        row=dict(market=identity[:2],code=identity[2:],date=1792720800,price=11440,vol=1)
        expected['timeline'].extend([{**row,'date':1792720800+i*60} for i in range(240)])
        expected['transdata'].extend([{**row,'buyorsell':8}]*2)
        evidence.append(dict(identity=identity,flags={'TIMELINE':[],'TRANSACTION':[]}))
    return dict(expected=expected,symbols=symbols,evidence=dict(securities=evidence),
                source_order=[dict(identity=i,raw={'price':1}) for i in SELECTED+HELD])


class FakeDB:
    readonly=True

    def __init__(self,case):
        self.case=case
        self.queries=[]
        self.targets={}
        self.columns=None
        self.engine='MergeTree'
        self.schema_calls=0
        self.change_uuid=False
        self.change_target=False
        self.bad_metadata=False

    def rows(self,sql):
        self.queries.append(sql)
        if not sql.startswith('SELECT '): raise AssertionError('Non-read query')
        if sql.startswith('SELECT version'): return [dict(version='26.4.2.10',timezone='Asia/Shanghai')]
        if 'FROM system.tables' in sql:
            self.schema_calls+=1
            return [dict(name=t,uuid='0246fece-c367-456b-8eda-f7a6eb44737'+str(i+self.schema_calls if self.change_uuid else i),
                         engine=self.engine,sorting_key='market, code, date',primary_key='market, code, date',
                         partition_key='market',create_table_query='reviewed DDL') for i,t in enumerate(('timeline','transdata'))]
        if 'FROM system.columns' in sql:
            columns=self.columns if self.columns is not None else COLUMNS+([('buyorsell','UInt8')] if "table='transdata'" in sql else [])
            return [dict(name=n,type=t,default_kind='',default_expression='') for n,t in columns]
        identity=next(i for i in SELECTED if "market='"+i[:2]+"'" in sql and "code='"+i[2:]+"'" in sql)
        if 'FROM hku_base.stock' in sql:
            kind=next(t for m,c,t in self.case['symbols'] if m+c==identity)
            return [dict(market=identity[:2],code=identity[2:],type=kind,valid=1,
                         startDate=20261024 if self.bad_metadata else 20000101,endDate=99999999)]
        table='timeline' if 'FROM hku_data.timeline' in sql else 'transdata'
        result=copy.deepcopy(self.targets.get((table,identity),[]))
        if self.change_target and self.queries.count(sql)>1:
            result=[dict(market=identity[:2],code=identity[2:],date=1792720800,price=1,vol=1)]
        return result


class PreflightTests(unittest.TestCase):
    def test_empty_targets_are_candidates_only_and_held_scope_excluded(self):
        case=fixture()
        db=FakeDB(case)
        plan,values=inspect(db,case)
        self.assertEqual(len(plan['units']),14)
        self.assertTrue(plan['reviewed_candidate_scope_clear'])
        self.assertEqual({u['state'] for u in plan['units']},{'EMPTY_CANDIDATE'})
        self.assertEqual({r['market']+r['code'] for rows in values.values() for r in rows},set(SELECTED))
        self.assertEqual(len(plan['held_identities']),2)
        self.assertTrue(all(q.startswith('SELECT ') for q in db.queries))

    def test_exact_duplicates_preserved_and_missing_duplicate_blocks_both_tables(self):
        case=fixture()
        db=FakeDB(case)
        identity=SELECTED[0]
        rows=[r for r in case['expected']['transdata'] if r['market']+r['code']==identity]
        db.targets[('transdata',identity)]=rows
        plan,_=inspect(db,case)
        trans=next(u for u in plan['units'] if u['identity']==identity and u['table'].endswith('transdata'))
        self.assertEqual(trans['state'],'EXACT_REUSABLE')
        db.targets[('transdata',identity)]=rows[:1]
        plan,_=inspect(db,case)
        self.assertTrue(all(u['blockers'] for u in plan['units'] if u['identity']==identity))
        trans=next(u for u in plan['units'] if u['identity']==identity and u['table'].endswith('transdata'))
        self.assertEqual(trans['missing_records'],1)

    def test_extra_or_changed_payload_is_conflict(self):
        row=dict(date=1,price=2)
        self.assertEqual(target_summary([row],[row,row])['state'],'CONFLICT')
        self.assertEqual(target_summary([row],[dict(date=1,price=3)])['state'],'CONFLICT')
        self.assertEqual(target_summary([row,row],[row,row])['missing_records'],0)

    def test_schema_and_writable_connections_refused(self):
        db=FakeDB(fixture())
        db.readonly=False
        with self.assertRaisesRegex(ValueError,'read-only'): schema(db)
        self.assertEqual(db.queries,[])
        db.readonly=True
        db.engine='ReplacingMergeTree'
        with self.assertRaisesRegex(ValueError,'engine'): schema(db)
        db.engine='MergeTree'
        db.columns=COLUMNS[:-1]
        with self.assertRaisesRegex(ValueError,'columns'): schema(db)

    def test_table_exchange_during_preflight_refused(self):
        case=fixture()
        db=FakeDB(case)
        db.change_uuid=True
        with self.assertRaisesRegex(ValueError,'UUID changed'): inspect(db,case)

    def test_source_flags_and_bad_metadata_hold_security_day(self):
        case=fixture()
        case['evidence']['securities'][0]['flags']['TRANSACTION']=['SINGLE_RECORD_REVIEW']
        db=FakeDB(case)
        plan,_=inspect(db,case)
        self.assertTrue(all(u['blockers'] for u in plan['units'] if u['identity']==SELECTED[0]))
        db.bad_metadata=True
        plan,_=inspect(db,case)
        self.assertTrue(all('METADATA_REQUIRES_REVIEW' in u['blockers'] for u in plan['units']))

    def test_target_changes_are_not_reported_as_clear(self):
        case=fixture()
        db=FakeDB(case)
        db.change_target=True
        plan,_=inspect(db,case)
        self.assertFalse(plan['reviewed_candidate_scope_clear'])
        self.assertTrue(all('TARGET_CHANGED_DURING_READ' in u['blockers'] for u in plan['units']))

    def test_read_scope_cannot_expand_to_other_tables_or_identities(self):
        db=FakeDB(fixture())
        for table,identity in [('day_k',SELECTED[0]),('timeline','SH501023')]:
            with self.assertRaises(ValueError): read_target(db,table,identity)
        self.assertEqual(db.queries,[])

    def test_cli_writes_verifiable_plan_and_no_held_candidates(self):
        case=fixture()
        db=FakeDB(case)
        def connection(url,user,password,readonly):
            self.assertTrue(readonly)
            return db
        modules={'hikyuu_clickhouse_auth':SimpleNamespace(load_auth=lambda:dict(url='fake',usr='fake',pwd='secret')),
                 'test_qmt_isolated':SimpleNamespace(Connection=connection)}
        with tempfile.TemporaryDirectory() as folder:
            output=io.StringIO()
            with patch('prepare_hikyuu_detail_first_release.BASE',Path(folder)),patch('prepare_hikyuu_detail_first_release.prepare',return_value=case),patch.dict(sys.modules,modules),patch('sys.argv',['preflight','--source-directory',folder]),patch('sys.stdout',output):
                main()
            report=json.loads(output.getvalue())
            path=Path(report['report_directory'])
            plan=json.loads((path/'plan.json').read_text())
            self.assertEqual(report['plan_sha256'],sha(canonical(plan)))
            self.assertFalse(report['publication_authorized'])
            for name,digest in plan['artifact_sha256'].items():
                self.assertEqual(digest,sha((path/name).read_bytes()))
            order=json.loads(gzip.decompress((path/'source-order.json.gz').read_bytes()))
            self.assertEqual({r['identity'] for r in order},set(SELECTED))
            self.assertNotIn('secret',(path/'plan.json').read_text())

    def test_cli_failure_is_no_writes_and_redacts_credentials(self):
        def fail(*args): raise ValueError('Failure with test-secret')
        modules={'hikyuu_clickhouse_auth':SimpleNamespace(load_auth=lambda:dict(url='fake',usr='fake',pwd='test-secret')),
                 'test_qmt_isolated':SimpleNamespace(Connection=fail)}
        with tempfile.TemporaryDirectory() as folder:
            output=io.StringIO()
            with patch('prepare_hikyuu_detail_first_release.BASE',Path(folder)),patch('prepare_hikyuu_detail_first_release.prepare',return_value=fixture()),patch.dict(sys.modules,modules),patch('sys.argv',['preflight','--source-directory',folder]),patch('sys.stdout',output):
                with self.assertRaises(SystemExit): main()
            report=json.loads(output.getvalue())
            self.assertFalse(report['production_writes'])
            self.assertNotIn('test-secret',output.getvalue())
            self.assertFalse((Path(report['report_directory'])/'plan.json').exists())


if __name__=='__main__': unittest.main()
