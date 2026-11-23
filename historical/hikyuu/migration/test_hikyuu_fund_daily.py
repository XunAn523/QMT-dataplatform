"""Fund-specific progress, native source evidence and uncertain-send recovery."""
from contextlib import ExitStack, contextmanager
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import hikyuu_fund_daily as target
import hikyuu_fund_daily_source as source
import run_hikyuu_daily_incremental as runner
from hikyuu_daily_wecom import message_for, notify_result
from hikyuu_daily_incremental import encode_rowbinary, epoch_from_stamp, FIELDS
from hikyuu_daily_recovery import DailyStageError


def save(path,value):
    Path(path).write_text(json.dumps(value,ensure_ascii=False),encoding='utf-8')


def bar(stamp,price=3.125):
    moment=dt.datetime.strptime(str(stamp),'%Y%m%d%H%M')
    return dict(year=moment.year,month=moment.month,day=moment.day,hour=moment.hour,minute=moment.minute,
                open=price,high=price,low=price,close=price,amount=10000.0,vol=200.0)


class API:
    def __init__(self,missing=None):
        self.calls=[]
        self.missing=missing
    def get_security_bars(self,category,market,code,offset,count):
        self.calls.append((category,market,code,offset))
        name=next(row['name'] for row in target.periods() if row['tdx_category']==category)
        stamp=202610210000 if name=='DAY' else 202610211300
        rows=[bar(202610200000 if name=='DAY' else 202610201300)]
        if self.missing != (name,code):
            rows.append(bar(stamp))
        return rows if offset==0 else []
    def get_index_bars(self,*args):
        return [bar(202610210000)]
    def disconnect(self):
        pass


class DB:
    def __init__(self,release):
        self.release=release
        self.host='127.0.0.1'
        self.auth=dict(url='http://127.0.0.1:8123',usr='fixture',pwd='secret')
        self.data={table:[] for table in target.PERIOD_TABLES.values()}
        self.sent=[]
        self.lose_response=False
        self.watermark=20261021
    def rows(self,sql):
        if sql=='SELECT timezone() AS timezone':
            return [{'timezone':'Asia/Shanghai'}]
        if 'FROM hku_base.stock' in sql:
            return [dict(market=row['market'],code=row['code'],type=row['classified_type'])
                    for row in self.release['plan']['identities']]
        if 'FROM hku_base.market' in sql:
            return [dict(market=market,lastDate=self.watermark) for market in target.MARKETS]
        if 'FROM system.mutations' in sql:
            return [{'rows':0}]
        if 'FROM system.tables' in sql:
            return [dict(database='hku_data',name=table,uuid='uuid-'+table,engine='MergeTree',
                         create_table_query='CREATE TABLE hku_data.'+table+' ENGINE=MergeTree ORDER BY (market,code,date)')
                    for table in sorted(self.data)]
        if 'FROM system.columns' in sql:
            return [dict(database='hku_data',table=table,name=name,position=index+1,type='String')
                    for table in sorted(self.data) for index,name in enumerate(FIELDS)]
        raise AssertionError(sql)
    def selected(self,sql):
        table=re.search(r'FROM hku_data\.([a-z0-9_]+)',sql)[1]
        keys=set(re.findall(r"\('([A-Z]+)','([0-9]+)'\)",sql))
        times=re.findall(r"toDateTime\('([0-9-]+) 00:00:00'\)",sql)
        lo=epoch_from_stamp(int(times[0].replace('-',''))*10000) if times else 0
        hi=epoch_from_stamp(int(times[1].replace('-',''))*10000) if len(times)>1 else 2**32
        return table,sorted((row for row in self.data[table] if (row['market'],row['code']) in keys
                             and lo<=row['date']<hi),key=lambda row:(row['market'],row['code'],row['date']))
    def binary(self,db,sql):
        table,rows=self.selected(sql)
        name=next(name for name,value in target.PERIOD_TABLES.items() if value==table)
        data=b''.join(encode_rowbinary(row,name) for row in rows)
        return dict(bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
    def counts(self,db,sql):
        return [{'rows':len(self.selected(sql)[1])}]
@contextmanager
def fixture(missing=None,api_factory=None):
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as name:
        root=Path(name)
        core=root/'core'
        core.mkdir()
        ids=[dict(market='SH',code='501001',classified_type=4),dict(market='SH',code='510300',classified_type=5),
             dict(market='SZ',code='159915',classified_type=5),dict(market='SZ',code='160105',classified_type=4)]
        release=dict(plan={'identities':ids},receipt=dict(publication_plan_sha256='b'*64,
            live_uuids={table:'uuid-'+table for table in target.PERIOD_TABLES.values()}))
        db=DB(release)
        release['schema']=target.schema_snapshot(db,target.periods())
        python=root/'venv/bin/python'
        package=root/'venv/lib/python3.12/site-packages/hikyuu/data/pytdx_to_clickhouse.py'
        package.parent.mkdir(parents=True)
        package.write_bytes(b'official fixture')
        factory=api_factory or (lambda:API(missing))
        api=factory()

        def capture(period,units,keys,output):
            return source.capture_period(period,units,keys,output,connector=factory,workers=2)

        def send(db,table,path,query_id):
            period=next(row for row in target.periods() if row['target_table']==table)
            unit=dict(rows=Path(path).stat().st_size//(44 if period['name']=='DAY' else 46),
                      start='2026-10-19',end='2026-10-24')
            values=target.verify_binary(path,period,unit,target.identities(release))
            for row in values:
                db.data[table].append(dict(zip(FIELDS,(row['market'].decode(),row['code'].decode(),
                    *(int(row[field]) for field in FIELDS[2:])))))
            db.sent.append((table,query_id))
            if db.lose_response:
                db.lose_response=False
                raise OSError('insert accepted but HTTP response lost')

        def client(db,directory,plan,release):
            cases,wanted=target.client_cases(plan,directory,release)
            actual=[]
            for table,rows in wanted.items():
                for row in rows:
                    matched=[live for live in db.data[table] if all(live[key]==row[key] for key in FIELDS)]
                    if len(matched)!=1:
                        raise ValueError('Client exact identity/timestamp not present')
                    actual.append(dict(table=table,market=row['market'],code=row['code'],
                        datetime=dt.datetime.fromtimestamp(row['date'],ZoneInfo('Asia/Shanghai')).strftime('%Y-%m-%d %H:%M:%S'),
                        **{field:row[field]/scale for field,scale in [('open',1000),('high',1000),('low',1000),
                            ('close',1000),('amount',10000),('volume',1000)]}))
            target.compare_client(wanted,actual)
            return len(cases)

        with ExitStack() as stack:
            for key,value in dict(CONTROL=core/'funds',DAILY_CONTROL=core,PYTHON=python,
                                  MODULE_SHA256=hashlib.sha256(package.read_bytes()).hexdigest()).items():
                stack.enter_context(patch.object(target,key,value))
            stack.enter_context(patch.object(target,'durable_json',side_effect=save))
            stack.enter_context(patch.object(target,'connect_tdx',return_value=api))
            stack.enter_context(patch.object(target,'tdx_dates_ready',return_value=True))
            stack.enter_context(patch.object(target,'capture_period',side_effect=capture))
            stack.enter_context(patch.object(target,'rowbinary_query',side_effect=db.binary))
            stack.enter_context(patch.object(target,'send_rowbinary',side_effect=send))
            stack.enter_context(patch.object(target,'verify_client',side_effect=client))
            stack.enter_context(patch.object(target,'client_preflight',return_value=60))
            stack.enter_context(patch.object(target,'read_rows',side_effect=db.counts))
            yield release,db,api


class FundDailyTests(unittest.TestCase):
    def prepare(self,release,db):
        return target.prepare(db,release,['2026-10-19','2026-10-20','2026-10-21'],'2026-10-21')

    def test_publish_and_replay_with_native_sparse_minutes_and_separate_progress(self):
        with fixture() as (release,db,api):
            directory,proof=self.prepare(release,db)
            self.assertEqual(db.sent,[])
            result=target.publish(db,directory,release)
            self.assertEqual(result['status'],target.SUCCESS)
            self.assertEqual(result['completed_steps'],6)
            self.assertEqual(result['client_sample_rows'],24)
            self.assertEqual(result['periods']['1MIN']['fund_rows'],4)
            minute=db.data['min_k'][0]
            self.assertEqual(minute['date'],epoch_from_stamp(202610211300))
            self.assertTrue(result['metadata_unchanged'])
            progress=target.verify_targets(db,release)
            self.assertEqual(progress['dates'],['2026-10-21'])
            self.assertEqual(progress['totals']['DAY'],{'BJ':0,'SH':2,'SZ':2})
            replay=target.publish(db,directory,release)
            self.assertFalse(replay['production_writes'])
            self.assertEqual(replay['reused_steps'],6)
            self.assertEqual(len(db.sent),6)
            self.assertIsNone(self.prepare(release,db)[0])

    def test_uncertain_committed_insert_blocks_automatic_retry_and_can_reconcile_own_plan(self):
        with fixture() as (release,db,api):
            directory,_=self.prepare(release,db)
            db.lose_response=True
            with self.assertRaises(DailyStageError):
                target.publish(db,directory,release)
            with self.assertRaises(DailyStageError):
                target.assert_clear()
            result=target.publish(db,directory,release)
            self.assertEqual(result['reused_steps'],1)
            self.assertEqual(len(db.sent),6)
            target.assert_clear()

    def test_attempted_but_empty_send_is_never_resent(self):
        with fixture() as (release,db,api):
            directory,proof=self.prepare(release,db)
            save(directory/'publish-attempt.json',dict(plan_sha256=proof['plan_sha256'],
                 batches={'DAY/2026-10-21':dict(state='MAYBE',query_id='unknown')}))
            with self.assertRaisesRegex(DailyStageError,'never resend'):
                target.publish(db,directory,release)
            self.assertEqual(db.sent,[])

    def test_active_day_without_any_minute_bars_is_not_silently_published(self):
        with fixture(('5MIN','510300')) as (release,db,api):
            with self.assertRaisesRegex(ValueError,'DAY/minute coverage differs'):
                self.prepare(release,db)
            self.assertEqual(db.sent,[])

    def test_changed_raw_evidence_stops_before_formal_write(self):
        with fixture() as (release,db,api):
            directory,_=self.prepare(release,db)
            path=next((directory/'source/DAY').glob('*.gz'))
            path.write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError,'raw TDX reply changed'):
                target.publish(db,directory,release)
            self.assertEqual(db.sent,[])

    def test_invalid_client_license_stops_before_any_fund_insert(self):
        with fixture() as (release,db,api):
            directory,_=self.prepare(release,db)
            with patch.object(target,'client_preflight',side_effect=ValueError('license invalid')):
                with self.assertRaises(DailyStageError) as error:
                    target.publish(db,directory,release)
            self.assertEqual(error.exception.report['failed_stage'],'fund_preflight')
            self.assertFalse(error.exception.report['production_writes'])
            self.assertEqual(db.sent,[])

    def test_preexisting_column_type_drift_is_rejected_before_capture_or_insert(self):
        with fixture() as (release,db,api):
            release['schema']['columns'][0]['type']='DifferentType'
            with self.assertRaisesRegex(ValueError,'schema differs'):
                self.prepare(release,db)
            self.assertEqual(db.sent,[])

    def test_accepted_cheap_loader_does_not_rehash_raw_files_but_live_audit_detects_drift(self):
        with fixture() as (release,db,api):
            directory,_=self.prepare(release,db)
            target.publish(db,directory,release)
            next((directory/'source/DAY').glob('*.gz')).unlink()
            self.assertEqual(target.accepted(release)['through'],'2026-10-21')
            db.data['min_k'][0]['close']+=1
            with self.assertRaisesRegex(ValueError,'payload differs'):
                target.verify_targets(db,release)

    def test_source_calendar_cannot_skip_an_unpublished_fund_date(self):
        progress=dict(dates=['2026-10-21'])
        with self.assertRaisesRegex(ValueError,'progress differ'):
            target.pending_dates(['2026-10-20','2026-10-22'],progress,'2026-10-22')
        self.assertEqual(target.pending_dates(['2026-10-20','2026-10-21','2026-10-22'],progress,'2026-10-22'),['2026-10-22'])
        self.assertEqual(target.pending_dates(['2026-10-20'],progress,'2026-10-20'),[])

    def test_two_releases_catch_up_without_rewriting_the_first_day_or_relabeling_the_week(self):
        class Friday(API):
            def get_security_bars(self,category,market,code,offset,count):
                if offset:
                    return []
                name=next(row['name'] for row in target.periods() if row['tdx_category']==category)
                if name=='WEEK':
                    return [bar(202610160000),bar(202610200000)]
                clock=0 if name=='DAY' else 1300
                return [bar(day*10000+clock) for day in (20261020,20261021,20261022,20261023)]
        with fixture(api_factory=Friday) as (release,db,api):
            db.watermark=20261023
            first,_=self.prepare(release,db)
            target.publish(db,first,release)
            old_day=list(db.data['day_k'])
            second,_=target.prepare(db,release,['2026-10-20','2026-10-21','2026-10-22','2026-10-23'],'2026-10-23')
            result=target.publish(db,second,release)
            self.assertEqual(result['accepted_dates'],['2026-10-22','2026-10-23'])
            self.assertEqual(result['completed_steps'],13)
            self.assertEqual([row for row in db.data['day_k'] if row['date']==epoch_from_stamp(202610210000)],old_day)
            self.assertEqual({row['date'] for row in db.data['week_k']},{epoch_from_stamp(202610200000)})
            progress=target.verify_targets(db,release)
            self.assertEqual(progress['dates'],['2026-10-21','2026-10-22','2026-10-23'])
            self.assertEqual(sum(progress['totals']['DAY'].values()),12)

    def test_long_units_wait_for_close_and_use_interval_instead_of_relabeling_tdx_dates(self):
        self.assertEqual(source.units_for('WEEK',['2026-10-21'],'2026-10-21',set()),[])
        self.assertEqual(source.units_for('WEEK',['2026-10-23'],'2026-10-23',set()),[
            dict(unit='2026-10-19',start='2026-10-19',end='2026-10-24')])
        self.assertEqual(source.units_for('MONTH',['2026-11-02'],'2026-11-02',set()),[
            dict(unit='2026-10-01',start='2026-10-01',end='2026-11-01')])
        self.assertEqual(source.units_for('YEAR',['2027-01-04'],'2027-01-04',set()),[
            dict(unit='2026-01-01',start='2026-01-01',end='2027-01-01')])
        self.assertEqual(source.units_for('WEEK',['2026-10-26'],'2026-10-26',{'2026-10-19'}),[])

    def test_fund_target_predicate_never_reads_equity_or_relabels_native_bar(self):
        db=DB(dict(plan={'identities':[]}))
        queries=[]
        expected=dict(bytes=0,sha256=hashlib.sha256(b'').hexdigest(),start='2026-10-19',end='2026-10-24')
        with patch.object(target,'rowbinary_query',side_effect=lambda db,sql:queries.append(sql) or dict(bytes=0,sha256=expected['sha256'])):
            state=target.target_state(db,dict(target_table='week_k'),expected,[('SH','510300')])
        self.assertEqual(state,'EXACT')
        self.assertIn("('SH','510300')",queries[0])
        self.assertNotIn('UPDATE',queries[0])
        self.assertIn('2026-10-19',queries[0])

    def test_shared_source_probe_sees_fund_lag_when_stock_index_watermark_is_current(self):
        with fixture() as (release,db,api),ExitStack() as stack:
            stack.enter_context(patch('hikyuu_fund_release.load_fund_release',return_value=release))
            stack.enter_context(patch('audit_hikyuu_daily_release.accepted_daily_release',return_value={'dates':['2026-10-20','2026-10-21']}))
            stack.enter_context(patch.object(runner,'auth_and_db',return_value=({},db)))
            stack.enter_context(patch.object(runner,'connect_tdx',return_value=api))
            stack.enter_context(patch.object(runner,'tdx_daily_dates',return_value=['2026-10-20','2026-10-21']))
            gate=stack.enter_context(patch.object(runner,'tdx_dates_ready',return_value=True))
            self.assertEqual(runner.pending_source_dates('2026-10-21'),['2026-10-21'])
            self.assertEqual(gate.call_args.args[1],['2026-10-21'])

    def test_fund_success_after_stock_noop_is_not_reported_as_no_new_data(self):
        core=dict(status='HIKYUU_DAILY_NO_NEW_KLINE_DATES_METADATA_VERIFIED_NO_WRITES',production_writes=False,accepted_dates=[])
        fund=dict(status=target.SUCCESS,production_writes=True,through='2026-10-21',accepted_dates=['2026-10-21'],
                  periods={'DAY':{'fund_rows':2000},'MONTH':{'fund_rows':0}},completed_steps=6,inserted_steps=6,reused_steps=0)
        with patch.object(runner,'run_stock_index',return_value=core),patch.object(target,'run',return_value=fund):
            result=runner.run(execute=True)
        self.assertEqual(result['status'],'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED')
        self.assertTrue(result['production_writes'])
        self.assertNotIn('MONTH',result['funds']['periods'])
        text=message_for(result)
        self.assertIn('DAY：基金 2000',text)
        self.assertIn('交易日期：2026-10-21',text)
        self.assertIn('完成 6 / 新增 6',text)

    def test_fund_failure_preserves_already_committed_stock_index_result(self):
        core=dict(status='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',production_writes=True,accepted_dates=['2026-10-21'])
        with patch.object(runner,'run_stock_index',return_value=core),patch.object(target,'run',side_effect=ValueError('TDX missing')):
            result=runner.run(execute=True)
        self.assertTrue(result['production_writes'])
        self.assertEqual(result['failed_stage'],'fund_prepare')
        self.assertEqual(result['stock_index_result']['status'],core['status'])
        self.assertIn('股票和指数：本次已发布并核验',message_for(result))

    def test_funds_only_never_reexecutes_stock_reference_updates(self):
        fund=dict(status=target.NO_NEW,production_writes=False,through='2026-10-20')
        with patch.object(runner,'run_stock_index') as stocks,patch.object(target,'run',return_value=fund) as funds:
            self.assertEqual(runner.run(execute=True,funds_only=True),fund)
            stocks.assert_not_called()
            funds.assert_called_once_with(None,True,plan_directory=None)

    def test_wecom_combines_classes_and_reports_fund_native_counts_without_sending_a_test(self):
        report=dict(status='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',production_writes=True,
            accepted_dates=['2026-10-21'],periods={'1MIN':{'stock_rows':100,'index_rows':20}},
            completed_steps=12,inserted_steps=12,reused_steps=0,funds=dict(status=target.SUCCESS,through='2026-10-21',
                accepted_dates=['2026-10-21'],held_identities=['SZ159047','SZ159089'],completed_steps=6,inserted_steps=6,
                reused_steps=0,periods={'1MIN':{'fund_rows':40,'nonstandard_session_counts':2}}))
        text=message_for(report)
        self.assertIn('1MIN：股票 100 / 指数 20 / 基金 40',text)
        self.assertIn('TDX 条数差异：1MIN 基金 2',text)
        self.assertIn('完成 18 / 新增 18',text)
        self.assertIn('基金水位：2026-10-21 / 暂缓身份 2',text)
        self.assertNotIn('raw_file',text)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            Path(directory,'wecom_webhook').write_text('https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test')
            sent=[]
            result=notify_result(report,execute=True,environ={'CREDENTIALS_DIRECTORY':directory},sender=lambda url,value:sent.append(value))
            self.assertEqual(result,{'wecom_notification':'SENT'})
            self.assertEqual(sent,[text])
        value=runner.console_summary(report)
        self.assertNotIn('funds',value)
        self.assertEqual(value['periods']['1MIN']['fund_rows'],40)
        self.assertEqual(value['fund_held_identities'],2)

    def test_source_probe_waits_silently_if_an_execute_run_owns_the_runner_lock(self):
        from contextlib import contextmanager
        @contextmanager
        def busy():
            raise BlockingIOError('busy')
            yield
        with patch.object(runner,'daily_run_lock',busy),patch.object(runner,'pending_source_dates') as probe, \
                patch('sys.argv',['runner','--source-probe']):
            self.assertEqual(runner.main(),3)
            probe.assert_not_called()


class FundNativeSourceTests(unittest.TestCase):
    def capture(self,api,name='1MIN',start='2026-10-21',end='2026-10-22'):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            period=next(row for row in target.periods() if row['name']==name)
            return source.capture_identity(api,period,[dict(unit=start,start=start,end=end)],('SH','510300'),Path(directory))

    def test_short_page_does_not_omit_older_bars_or_the_first_requested_day(self):
        class Pages(API):
            def get_security_bars(self,category,market,code,offset,count):
                self.calls.append(offset)
                return [bar(202610211300),bar(202610211400)] if offset==0 else [bar(202610201500),bar(202610210931)]
        api=Pages()
        result=self.capture(api)
        self.assertEqual(api.calls,[0,2,0])
        self.assertEqual([row['date'] for row in result['rows']['2026-10-21']],
                         [epoch_from_stamp(stamp) for stamp in (202610210931,202610211300,202610211400)])

    def test_overlapping_pages_fail_instead_of_deduplicating_source_records(self):
        class Pages(API):
            def get_security_bars(self,category,market,code,offset,count):
                return [bar(202610211300),bar(202610211400)] if offset==0 else [bar(202610211300)]
        with self.assertRaisesRegex(ValueError,'unordered or overlapping'):
            self.capture(Pages())

    def test_repeated_none_retains_the_limited_boundary_evidence(self):
        class NoneAPI(API):
            def get_security_bars(self,*args): return None
        value=self.capture(NoneAPI())
        self.assertEqual(value['receipt']['boundary'],'REPEATED_NONE_WITH_LIVE_SENTINEL_NOT_ABSENCE_PROOF')
        self.assertEqual(value['requests'],4)
        class Disconnected(NoneAPI):
            def get_index_bars(self,*args): return None
        with self.assertRaises(ConnectionError):
            self.capture(Disconnected())

    def test_newer_unselected_live_bar_drift_does_not_corrupt_closed_date_capture(self):
        class Changing(API):
            call_number=0
            def get_security_bars(self,*args):
                self.call_number+=1
                return [bar(202610191300),bar(202610201300),bar(202610211300,3+self.call_number)]
        result=self.capture(Changing(),start='2026-10-20',end='2026-10-21')
        self.assertEqual(len(result['rows']['2026-10-20']),1)
        self.assertEqual(result['rows']['2026-10-20'][0]['close'],3125)

    def test_a_closed_week_keeps_tdx_tuesday_label_instead_of_changing_it_to_friday(self):
        class Weekly(API):
            def get_security_bars(self,*args): return [bar(202610160000),bar(202610200000)]
        result=self.capture(Weekly(),name='WEEK',start='2026-10-19',end='2026-10-24')
        self.assertEqual(result['rows']['2026-10-19'][0]['date'],epoch_from_stamp(202610200000))


if __name__=='__main__':
    unittest.main()
