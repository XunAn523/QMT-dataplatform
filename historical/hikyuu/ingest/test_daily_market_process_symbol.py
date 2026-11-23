from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import Mock,patch

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
from historical.hikyuu.ingest.daily_market_process_symbol import process_symbol, guard_other_bundle_attempts


class FakeDB:
    def __init__(self, fail_table=None):
        self.tables={}
        self.requests=[]
        self.fail_table=fail_table
    def rows(self,sql,**kwargs):
        if 'system.query_log' in sql:
            return [{'n': 1}]
        table=re.search(r'FROM hku_data\.(\w+)',sql).group(1)
        code=re.search(r"code='(\d+)'",sql).group(1)
        market=re.search(r"market='(\w+)'",sql).group(1)
        bounds=[int(v) for v in re.findall(r'toDateTime\((\d+)\)',sql)]
        first,last=(bounds[0],bounds[-1])
        return sorted([dict(r) for r in self.tables.get(table,[]) if r['market']==market and r['code']==code
                       and first<=r['date']<=last],key=lambda row:row['date'])
    def request(self,sql,**kwargs):
        table=re.search(r'(?:INTO|TABLE) hku_data\.(\w+)',sql).group(1)
        if table == self.fail_table: raise TimeoutError('unknown result')
        self.requests.append(table)
        if sql.startswith('INSERT'):
            self.tables.setdefault(table,[]).extend(json.loads(line) for line in sql.split('\n')[1:])
        else:
            updates=sql.split(' UPDATE ',1)[1].split(' WHERE ',1)[0].split(' IN PARTITION ',1)[0]
            changes={pair.split('=')[0]:int(pair.split('=')[1]) for pair in updates.split(',')}
            self.tables[table][0].update(changes)


class DailySymbolProcessingTests(unittest.TestCase):
    def test_new_source_bundle_cannot_bypass_an_unfinished_prior_insert(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=self.sample(root,'2026-11-04',100)
            old=Path(root)/'work'/'runs'/'2026-11-04'/'600519_SH'/'min5_k'/('f'*64)
            old.mkdir(parents=True)
            (old/'insert-attempt.json').write_text(json.dumps(dict(status='INSERT_PENDING_OR_ATTEMPTED')))
            current=old.parent/digest; current.mkdir()
            (current/'insert-attempt.json').write_text(json.dumps(dict(status='INSERT_PENDING_OR_ATTEMPTED')))
            from historical.hikyuu.ingest import daily_market_process_symbol as module
            with patch.object(module,'insert_missing',wraps=module.insert_missing) as insert:
                result=self.process(db,folder,digest,root)
            self.assertFalse(any(call.args[1]=='min5_k' for call in insert.call_args_list))
        period=next(r for r in result['periods'] if r['table']=='min5_k')
        self.assertEqual(period['status'],'REVIEW_REQUIRED')
        self.assertNotIn('min5_k',db.requests)

    def test_verified_prior_bundle_does_not_block_new_source(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=self.sample(root,'2026-11-04',100)
            old=Path(root)/'work'/'runs'/'2026-11-04'/'600519_SH'/'min5_k'/('f'*64)
            old.mkdir(parents=True)
            identity=dict(table='min5_k',code='600519.SH',trade_day='2026-11-04',bundle_sha256='f'*64)
            qid='terminal-daily-insert-'+'a'*32
            (old/'insert-attempt.json').write_text(json.dumps(dict(status='VERIFIED',identity=identity,query_id=qid)))
            (old/'insert-completed.json').write_text(json.dumps(dict(
                status='DAILY_PERIOD_INSERT_VERIFIED',identity=identity,query_id=qid)))
            result=self.process(db,folder,digest,root)
        self.assertEqual(result['status'],'SYMBOL_VERIFIED')

    def test_prior_receipt_must_match_attempt_for_both_kinds(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            old=Path(root)/('f'*64); old.mkdir()
            for kind in ('insert','revision'):
                identity=dict(table='week_k',code='600519.SH',
                    **({'trade_day':'2026-11-04','bundle_sha256':'f'*64} if kind=='insert'
                       else {'as_of':'2026-11-04','snapshot_sha256':'f'*64}))
                qid='terminal-daily-'+kind+'-'+'a'*32
                marker=old/(kind+'-attempt.json'); receipt=old/(kind+'-completed.json')
                marker.write_text(json.dumps(dict(status='VERIFIED',identity=identity,query_id=qid)))
                valid=dict(status='DAILY_PERIOD_'+kind.upper()+'_VERIFIED',identity=identity,query_id=qid)
                for bad in ({},dict(valid,query_id='other'),dict(valid,identity={}),dict(valid,status='FAILED')):
                    receipt.write_text(json.dumps(bad))
                    with self.assertRaises(ValueError):
                        guard_other_bundle_attempts(Path(root)/'unused','week_k','600519.SH','2026-11-04','')
                receipt.write_text(json.dumps(valid))
                guard_other_bundle_attempts(Path(root)/'unused','week_k','600519.SH','2026-11-04','')
                marker.unlink(); receipt.unlink()

    def test_unknown_previous_day_revision_blocks_same_long_period(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=self.sample(root,'2026-11-05',101)
            old=Path(root)/'work'/'runs'/'2026-11-04'/'600519_SH'/'week_k'/('f'*64)
            old.mkdir(parents=True)
            (old/'revision-attempt.json').write_text(json.dumps(dict(status='MUTATION_PENDING_OR_ATTEMPTED')))
            result=self.process(db,folder,digest,root)
        period=next(r for r in result['periods'] if r['table']=='week_k')
        self.assertEqual(period['status'],'REVIEW_REQUIRED')
        self.assertNotIn('week_k',db.requests)

    def test_daily_symbol_does_not_write_over_uncertain_recent_period(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=self.sample(root,'2026-11-05',101)
            recent=Path(root)/'recent'
            old=recent/('a'*64)/'closed-runs'/'600519_SH'/'week_k'/'2026-11-08'/('f'*64)
            old.mkdir(parents=True)
            (old/'insert-attempt.json').write_text(json.dumps(dict(status='INSERT_PENDING_OR_ATTEMPTED')))
            result=process_symbol(db,folder,digest,Path(root)/'work',allowed_symbols={'600519.SH'},
                calendar_check=lambda market,day:True,lock_factory=self.lock,recent_root=recent)
        period=next(r for r in result['periods'] if r['table']=='week_k')
        self.assertEqual(period['status'],'REVIEW_REQUIRED')
        self.assertNotIn('week_k',db.requests)

    def sample(self, root, day, volume, *, source_attempt=None):
        zone=timezone(timedelta(hours=8))
        stamp=day.replace('-','')
        at=datetime.fromisoformat(day+'T16:00:00').replace(tzinfo=zone)
        labels={'1w':'20261108','1mon':'20261130','1q':'20261231','1hy':'20261231','1y':'20261231'}
        api=Mock()
        def get(fields,codes,**kwargs):
            period=kwargs['period']
            label=labels.get(period,stamp if period=='1d' else stamp+'150000')
            fmt='%Y%m%d' if len(label)==8 else '%Y%m%d%H%M%S'
            ms=int(datetime.strptime(label,fmt).replace(tzinfo=zone).timestamp()*1000)
            frame=pd.DataFrame([dict(time=ms,open=12,high=13,low=11,close=12,volume=volume,amount=300)],index=[label])
            return {codes[0]:frame}
        api.get_market_data_ex.side_effect=get
        report,raw=collect_candidate(api,'600519.SH',day,at)
        if source_attempt is not None: report['source_attempt']=source_attempt
        files=bundle_files(report,raw)
        folder=Path(root)/('bundle-'+stamp)
        folder.mkdir()
        for name,data in files.items(): (folder/name).write_bytes(data)
        return folder,sha(files['bundle.json'])
    @contextmanager
    def lock(self,table):
        self.locked.append(table)
        yield
    def process(self,db,folder,digest,root,calendar=True):
        return process_symbol(db,folder,digest,Path(root)/'work',allowed_symbols={'600519.SH'},
                              calendar_check=lambda market,day:calendar,lock_factory=self.lock)
    def setUp(self): self.locked=[]
    def test_first_day_replay_and_next_day_long_period_revision(self):
        db=FakeDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            first,first_sha=self.sample(root,'2026-11-04',100)
            second,second_sha=self.sample(root,'2026-11-05',101)
            result=self.process(db,first,first_sha,root)
            replay=self.process(db,first,first_sha,root)
            next_day=self.process(db,second,second_sha,root)
        self.assertEqual(result['status'],'SYMBOL_VERIFIED',result)
        self.assertEqual(replay['status'],'SYMBOL_VERIFIED')
        self.assertTrue(all(not item['production_writes'] for item in replay['periods']))
        self.assertEqual(next_day['status'],'SYMBOL_VERIFIED',next_day)
        revisions=[p for p in next_day['periods'] if p.get('receipt_status')=='DAILY_PERIOD_REVISION_VERIFIED']
        self.assertEqual(len(revisions),5)
        self.assertEqual(sum(p['mutations_this_run'] for p in revisions),5)
        self.assertEqual(sum(p['mutations_this_run'] for p in replay['periods']),0)
        self.assertEqual(len(db.requests),24)
    def test_calendar_and_one_period_failure_do_not_write_otherwise(self):
        db=FakeDB(fail_table='min5_k')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=self.sample(root,'2026-11-04',100)
            not_day=self.process(db,folder,digest,root,calendar=False)
            self.assertEqual(not_day['status'],'TRADING_DAY_UNCONFIRMED')
            self.assertEqual(db.requests,[])
            result=self.process(db,folder,digest,root)
        self.assertEqual(result['status'],'SYMBOL_PARTIAL_REQUIRES_REVIEW')
        self.assertEqual(next(r for r in result['periods'] if r['table']=='min5_k')['status'],'REVIEW_REQUIRED')
        self.assertEqual(sum(r['status']=='VERIFIED' for r in result['periods']),11,result)

    def test_lost_insert_response_recovers_exact_readback_without_second_insert(self):
        class LostAckDB(FakeDB):
            def request(self, sql, **kwargs):
                super().request(sql, **kwargs)
                if sql.startswith('INSERT INTO hku_data.min5_k '):
                    raise TimeoutError('response lost after insert')
        db=LostAckDB()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as root:
            folder,digest=self.sample(root,'2026-11-04',100)
            result=self.process(db,folder,digest,root)
        period=next(r for r in result['periods'] if r['table']=='min5_k')
        self.assertEqual(result['status'],'SYMBOL_VERIFIED')
        self.assertTrue(period['recovered_from_unknown_outcome'])
        self.assertEqual(period['production_writes'],'UNKNOWN')
        self.assertEqual(period['inserted_this_run'],0)
        self.assertEqual(db.requests.count('min5_k'),1)


if __name__ == '__main__':
    unittest.main()
