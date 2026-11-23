import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

import publish_hikyuu_minute_gaps as task
import hikyuu_minute_gap_release as r
import hikyuu_extended_history as ext
from hikyuu_daily_incremental import FIELDS, encode_rowbinary, sha256_file


def save(path,value):
    Path(path).write_text(json.dumps(value),encoding='utf-8')


class MinuteGapTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.source=self.root/'source'
        self.control=self.root/'control'
        self.control.mkdir()
        self.patches=[patch.object(r,'SOURCE',self.source),patch.object(r,'ROOT',self.control),
                      patch.object(task,'durable_json',save)]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)
        self.old=(1709775060,100,101,99,100,50,40)
        self.new=(1709775120,200,201,199,200,60,45)

    def batch(self,name='1MIN',rows=None):
        rows=rows or [self.new]
        b=dict(period=name,market='SZ',code='000001',kind='EQUITY',valid=1,
               rows=len(rows),file=name+'/SZ000001/missing.rowbinary')
        path=self.source/b['file']
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_bytes(b''.join(encode_rowbinary(dict(zip(FIELDS,('SZ','000001',*row))),name) for row in rows))
        b['sha256']=sha256_file(path)
        b['protected']=r.fingerprint(b,[self.old,self.old])
        return b

    def db(self,rows):
        return Mock(rows=Mock(return_value=[dict(payloads=rows)]))

    def test_all_five_periods_preserve_old_duplicates_and_exact_payload(self):
        for name in r.TABLES:
            b=self.batch(name)
            self.assertEqual(r.reconcile(self.db([self.old,self.old]),b,'2026-10-23'),'EMPTY')
            self.assertEqual(r.reconcile(self.db([self.new,self.old,self.old]),b,'2026-10-23'),'EXACT')
            with self.assertRaisesRegex(ValueError,'Protected'):
                r.reconcile(self.db([self.old,self.new]),b,'2026-10-23')
            with self.assertRaisesRegex(ValueError,'conflicts or duplicates'):
                r.reconcile(self.db([self.old,self.old,self.new,self.new]),b,'2026-10-23')

    def test_partial_and_changed_candidates_fail(self):
        other=(self.new[0]+60,*self.new[1:])
        b=self.batch(rows=[self.new,other])
        with self.assertRaisesRegex(ValueError,'Partial'):
            r.reconcile(self.db([self.old,self.old,self.new]),b,'2026-10-23')
        with self.assertRaisesRegex(ValueError,'conflicts'):
            r.reconcile(self.db([self.old,self.old,(self.new[0],999,*self.new[2:])]),b,'2026-10-23')

    def test_tamper_and_path_escape_fail(self):
        b=self.batch()
        (self.source/b['file']).write_bytes(b'bad')
        with self.assertRaisesRegex(ValueError,'bytes changed'):
            r.payload_path(b)
        b['file']='../missing.rowbinary'
        with self.assertRaisesRegex(ValueError,'path'):
            r.payload_path(b)

    def test_recheck_reads_full_old_history_but_not_later_daily_rows(self):
        b=self.batch()
        db=self.db([self.old,self.old])
        r.live_rows(db,b,'2026-10-23')
        sql=db.rows.call_args.args[0]
        self.assertIn("date<toDateTime('2026-10-24 00:00:00','Asia/Shanghai')",sql)
        self.assertNotIn('date>=',sql)
        self.assertIn('FROM hku_data.min_k',sql)
        self.assertIn("code='000001'",sql)

    def test_sample_window_is_one_minute_even_for_60min(self):
        batches=[self.batch(name) for name in r.TABLES]
        cases,expected=task.samples(dict(batches=batches))
        self.assertEqual(len(cases),5)
        for case in cases:
            start=dt.datetime.strptime(str(case['start']),'%Y%m%d%H%M')
            end=dt.datetime.strptime(str(case['end']),'%Y%m%d%H%M')
            self.assertEqual((end-start).total_seconds(),60)
            self.assertEqual(len(expected[case['table']]),1)

    def test_exact_key_filter_keeps_neighbor_and_old_duplicate(self):
        import numpy as np
        b=self.batch()
        raw=b''.join(encode_rowbinary(dict(zip(FIELDS,('SZ','000001',*v))),'1MIN') for v in [self.old,self.old,self.new])
        result=ext.remove_added(raw,'1MIN',{(b'SZ',b'000001'):np.array([self.new[0]],dtype='<u4')})
        self.assertEqual(result,raw[:92])

    def test_count_is_scoped_by_kind_market_and_cutoff(self):
        b=self.batch()
        with patch.object(r,'load_release',return_value=dict(plan=dict(batches=[b]))):
            self.assertEqual(r.count('1MIN','EQUITY','SZ'),1)
            self.assertEqual(r.count('1MIN','INDEX','SZ'),0)
            self.assertEqual(r.count('1MIN','EQUITY','SH'),0)
            self.assertEqual(r.count('1MIN',before=self.new[0]),0)
            self.assertEqual(r.count('1MIN',before=self.new[0]+1),1)

    def test_unresolved_journal_blocks_daily(self):
        save(self.control/'attempt.json',dict(status='PUBLISHING'))
        with self.assertRaisesRegex(ValueError,'unresolved'):
            r.assert_resolved()
        r.assert_resolved(own=True)
        save(self.control/'attempt.json',dict(status='COMPLETE'))
        with self.assertRaisesRegex(ValueError,'unresolved'):
            r.assert_resolved()

    def test_audit_filter_is_not_enabled_for_normal_daily_target_check(self):
        import hikyuu_daily_incremental as daily
        expected=dict(bytes=46,sha256='x')
        with patch.object(daily,'rowbinary_query',return_value=expected) as normal, \
             patch.object(ext,'baseline_query',return_value=expected) as audit:
            daily.equity_target_state(Mock(),dict(name='1MIN',target_table='min_k'),'2026-10-23',expected)
            normal.assert_called_once()
            audit.assert_not_called()
            daily.equity_target_state(Mock(),dict(name='1MIN',target_table='min_k'),'2026-10-23',expected,accepted_audit=True)
            audit.assert_called_once()

    def test_send_timeout_is_not_resent_and_exact_resume_is_allowed(self):
        from publish_hikyuu_daily_incremental import insert_or_reuse
        import publish_hikyuu_daily_incremental as publisher
        marker=self.control/'marker.json'
        send=Mock(side_effect=TimeoutError('uncertain'))
        with patch.object(publisher,'durable_json',save):
            with self.assertRaises(TimeoutError):
                insert_or_reuse(marker,'EMPTY','x',send)
            with self.assertRaisesRegex(ValueError,'Earlier send'):
                insert_or_reuse(marker,'EMPTY','x',send)
            self.assertEqual(insert_or_reuse(marker,'EXACT','x',send),'REUSED')
        send.assert_called_once()

    def test_publish_and_replay_send_each_batch_only_once(self):
        import publish_hikyuu_daily_incremental as publisher
        batches=[self.batch(name) for name in r.TABLES]
        plan=dict(batches=batches,periods=[dict(name=n,target_table=t) for n,t in r.TABLES.items()],
                  through='2026-10-23',schema={'same':True})
        save(self.control/'plan.json',plan)
        data={b['period']:[self.old,self.old] for b in batches}
        def send(db,table,path,query_id):
            name=next(n for n,t in r.TABLES.items() if t==table)
            data[name].append(self.new)
        with ExitStack() as stack:
            stack.enter_context(patch.object(r,'live_rows',side_effect=lambda db,b,t:list(data[b['period']])))
            stack.enter_context(patch.object(task,'schema_snapshot',return_value=plan['schema']))
            stack.enter_context(patch.object(task,'watermarks',return_value=[dict(market='SZ',lastDate=20261023)]))
            stack.enter_context(patch.object(task,'client_verify',return_value=5))
            stack.enter_context(patch.object(task,'client_check',return_value=5))
            stack.enter_context(patch.object(r,'load_release',return_value={'plan':plan}))
            stack.enter_context(patch.object(publisher,'durable_json',save))
            sender=stack.enter_context(patch.object(task,'send_rowbinary',side_effect=send))
            for number in (1,2):
                output=self.root/str(number)
                output.mkdir()
                result=task.publish(Mock(),plan,output)
                self.assertEqual(result['inserted_batches'],5 if number==1 else 0)
                self.assertEqual(result['reused_batches'],0 if number==1 else 5)
                self.assertEqual(r.read(self.control/'attempt.json')['status'],'COMPLETE')
            self.assertEqual(sender.call_count,5)

    def test_preflight_uses_exact_source_epochs_not_date_only_text(self):
        b=self.batch()
        b.update(source_bounds=[self.old[0],self.new[0]],comparison=dict(
            source_first='2024-03-07',source_last='2024-03-07',
            live_rows=2,live_before_sha256=b['protected']['sha256']))
        with patch.object(task,'fixed_candidates',return_value=(dict(schema={'same':True},snapshot=dict(through='2026-10-23')),[b])), \
             patch.object(task,'enabled_periods',return_value=[dict(name=n,target_table=t) for n,t in r.TABLES.items()]), \
             patch.object(task,'load_registry'),patch.object(task,'pending_mutations'), \
             patch.object(task,'schema_snapshot',return_value={'same':True}), \
             patch.object(task,'watermarks',return_value=[]), \
             patch.object(r,'live_rows',return_value=[self.old,self.old]):
            plan=task.prepare(Mock())
        self.assertEqual(plan['batches'][0]['protected'],r.fingerprint(b,[self.old,self.old]))

    def test_fixed_native_source_receipts_and_candidate_bytes(self):
        from zoneinfo import ZoneInfo
        batches=[self.batch(name) for name in r.TABLES]
        details=[]
        for b in batches:
            path=(self.source/b['file']).parent
            (path/'source.rowbinary').write_bytes(b''.join(encode_rowbinary(
                dict(zip(FIELDS,('SZ','000001',*v))),b['period']) for v in (self.old,self.new)))
            stamps=[int(dt.datetime.fromtimestamp(v[0],ZoneInfo('Asia/Shanghai')).strftime('%Y%m%d%H%M'))
                    for v in (self.old,self.new)]
            save(path/'source.json',dict(rows=2,first=stamps[0],last=stamps[1],issues={},
                files={'source.rowbinary':dict(sha256=sha256_file(path/'source.rowbinary'))}))
            save(path/'comparison.json',dict(missing=1,timestamp_review_rows=0,
                files={'missing.rowbinary':dict(sha256=b['sha256'])}))
            details.append(dict(period=b['period'],market='SZ',code='000001',path=b['period']+'/SZ000001',
                source_sha256=sha256_file(path/'source.json'),comparison_sha256=sha256_file(path/'comparison.json')))
        save(self.source/'plan.json',dict(scope=[dict(market='SZ',code='000001',kind='EQUITY',valid=1)]))
        save(self.source/'details.json',details)
        plan_sha=sha256_file(self.source/'plan.json')
        save(self.source/'report.json',dict(status=task.source.SUCCESS,source_errors=0,missing_rows=273323,plan_sha256=plan_sha))
        with patch.object(r,'SOURCE_SHA',plan_sha),patch.object(r,'DETAILS_SHA',sha256_file(self.source/'details.json')), \
             patch.object(r,'COUNTS',dict.fromkeys(r.TABLES,1)):
            _,actual=task.fixed_candidates()
        self.assertEqual(len(actual),5)
        self.assertTrue(all(b['source_bounds']==[self.old[0],self.new[0]] for b in actual))


if __name__=='__main__':
    unittest.main()
