import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.prepare_daily_market_supplements import plan_day
from historical.hikyuu.ingest.test_daily_market_supplement_calendar import SupplementCalendarTests
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import sha
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
from historical.hikyuu.ingest.daily_market_calendar_bundle import encode as calendar_encode
from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical
from historical.hikyuu.ingest.daily_scratch_publication import digest
from historical.hikyuu.ingest.market_daily_schedule import PERIODS
from historical.hikyuu.ingest.prepare_daily_market_supplements import verified_weekend_closure, weekend_closed_by_evidence


class PrepareDailySupplementsTests(unittest.TestCase):
    def test_verified_discovery_with_missing_publication_is_deferred(self):
        from historical.hikyuu.ingest import prepare_daily_market_supplements as module
        import io
        from contextlib import redirect_stdout
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve(); plans=root/'plans'; plans.mkdir()
            discovery=root/'daily_incremental'/'stock-discovery'/'run_test'; discovery.mkdir(parents=True)
            (discovery/'report.json').write_text(json.dumps(dict(status='STOCK_DISCOVERY_VERIFIED',candidates=1)))
            delivery=SimpleNamespace(BASE=root,PLAN_ROOT=plans,CALENDAR_ROOT=root/'calendar',RUN_ROOT=root/'runs',
                                     auth_and_db=lambda:(None,object()))
            modules={'historical.hikyuu.ingest.run_daily_market_delivery':delivery,
                     'historical.hikyuu.ingest.prepare_daily_market_plan':SimpleNamespace(OUTPUT=plans/'output'),
                     'reference_supplement_evidence':SimpleNamespace(verified_additions=lambda *_:[],verified_existing_observations=lambda *_:[])}
            with patch.dict('sys.modules',modules), patch.object(module,'os',SimpleNamespace(name='posix',geteuid=lambda:0)), \
                 patch('sys.argv',['planner']), redirect_stdout(io.StringIO()) as captured:
                result=module.main()
            details=json.loads(captured.getvalue())
            self.assertEqual(result,2)
            self.assertEqual(details['counts']['deferred'],1)
            self.assertEqual(details['deferred_examples'][0]['error_type'],'MISSING_DISCOVERY_PUBLICATION')

    def test_missing_original_plan_requires_review_instead_of_success(self):
        from historical.hikyuu.ingest import prepare_daily_market_supplements as module
        import io
        from contextlib import redirect_stdout
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve(); plans=root/'plans'; plans.mkdir()
            discovery=root/'daily_incremental'/'stock-discovery'/'run_test'; discovery.mkdir(parents=True)
            (discovery/'report.json').write_text(json.dumps(dict(status='STOCK_DISCOVERY_VERIFIED',
                                                                   publication_directory='verified',candidates=1)))
            now=datetime.now(timezone(timedelta(hours=8)))
            additions=[dict(startDate=int(now.strftime('%Y%m%d')))]
            delivery=SimpleNamespace(BASE=root,PLAN_ROOT=plans,CALENDAR_ROOT=root/'calendar',RUN_ROOT=root/'runs',
                                     auth_and_db=lambda:(None,object()))
            modules={'historical.hikyuu.ingest.run_daily_market_delivery':delivery,
                     'historical.hikyuu.ingest.prepare_daily_market_plan':SimpleNamespace(OUTPUT=plans/'output'),
                     'reference_supplement_evidence':SimpleNamespace(verified_additions=lambda *_:additions,verified_existing_observations=lambda *_:additions)}
            with patch.dict('sys.modules',modules), patch.object(module,'os',SimpleNamespace(name='posix',geteuid=lambda:0)), \
                 patch('sys.argv',['planner']), redirect_stdout(io.StringIO()) as captured:
                result=module.main()
            details=json.loads(captured.getvalue())
            self.assertEqual(result,2)
            self.assertEqual(details['counts']['deferred'],1)
            self.assertEqual(details['deferred_examples'][0]['error_type'],'MISSING_ORIGINAL_PLAN')

    def test_weekend_proof_requires_calendar_bound_to_verified_ack(self):
        class Api:
            def get_trading_calendar(self,*args): return ['20261106','20261109','20261110']
            def get_trading_dates(self,*args):
                return [int(datetime(2026,11,d,tzinfo=timezone(timedelta(hours=8))).timestamp()*1000)
                        for d in (6,9,10)]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve(); plans=root/'plans'; calendars=root/'calendars'; runs=root/'runs'
            plans.mkdir(); calendars.mkdir(); runs.mkdir()
            catalog=[dict(code=x[:6],market=x[-2:],type=11 if x.endswith('.BJ') else 1,valid=1)
                     for x in HOLDINGS]
            day='2026-11-10'; original=canonical(build_plan(catalog,day)); plan_sha=sha(original)
            (plans/('plan_'+plan_sha+'.json')).write_bytes(original)
            (plans/('reference_'+day+'.json')).write_text(json.dumps(dict(
                schema='terminal-daily-plan-reference-v1',trade_day=day,plan_sha256=plan_sha)))
            evidence=capture_calendar(Api(),day,datetime(2026,11,10,16,tzinfo=timezone(timedelta(hours=8))))
            calendar=calendar_encode(evidence,plan_sha)
            (calendars/('calendar_'+sha(calendar)+'.json')).write_bytes(calendar)
            ackdir=runs/('run_'+plan_sha)/'hikyuu_terminal_daily_results'; ackdir.mkdir(parents=True)
            ack=dict(schema='terminal-daily-symbol-result-v1',status='SYMBOL_VERIFIED',
                     plan_sha256=plan_sha,trade_day=day,code=HOLDINGS[0],bundle_sha256='1'*64,
                     cache_cleanup_authorized=False,production_writes=True,calendar_evidence_sha256=digest(evidence),
                     periods=[dict(table=t,status='VERIFIED') for t,_ in PERIODS])
            path=ackdir/('1'*64+'.json'); path.write_text(json.dumps(ack))
            kwargs=dict(plan_root=plans,calendar_root=calendars,run_root=runs)
            class FixedDatetime(datetime):
                @classmethod
                def now(cls,tz=None): return cls(2026,11,11,12,tzinfo=tz)
            with patch('historical.hikyuu.ingest.prepare_daily_market_supplements.datetime',FixedDatetime):
                self.assertTrue(verified_weekend_closure('2026-11-07',**kwargs))
                ack['calendar_evidence_sha256']='0'*64; path.write_text(json.dumps(ack))
                verified_weekend_closure.cache_clear()
                self.assertFalse(verified_weekend_closure('2026-11-07',**kwargs))

    def test_weekend_requires_three_stable_calendars_bracketing_target(self):
        class Api:
            def get_trading_calendar(self,*args): return ['20261106','20261109','20261110']
            def get_trading_dates(self,*args):
                return [int(datetime(2026,11,d,tzinfo=timezone(timedelta(hours=8))).timestamp()*1000)
                        for d in (6,9,10)]
        evidence=capture_calendar(Api(),'2026-11-10',datetime(2026,11,10,16,tzinfo=timezone(timedelta(hours=8))))
        self.assertTrue(weekend_closed_by_evidence('2026-11-07',evidence))
        self.assertTrue(weekend_closed_by_evidence('2026-11-08',evidence))
        self.assertFalse(weekend_closed_by_evidence('2026-11-09',evidence))
        evidence['markets']['BJ']['stable']=False
        self.assertFalse(weekend_closed_by_evidence('2026-11-07',evidence))

    def test_weekend_requires_unscheduled_marker_no_run_and_verified_evidence(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve()
            plans,calendars,runs,manifests=(root/'plans',root/'calendars',root/'runs',root/'manifests')
            plans.mkdir(); runs.mkdir()
            catalog=[dict(code=x[:6],market=x[-2:],type=11 if x.endswith('.BJ') else 1,valid=1)
                     for x in HOLDINGS]
            day='2026-11-07'; original=canonical(build_plan(catalog,day)); plan_sha=sha(original)
            (plans/('plan_'+plan_sha+'.json')).write_bytes(original)
            ref=plans/('reference_'+day+'.json')
            def write_ref(status):
                ref.write_text(json.dumps(dict(schema='terminal-daily-plan-reference-v1',trade_day=day,
                                               plan_sha256=plan_sha,reference_status=status)))
            additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)]
            kwargs=dict(plan_root=plans,calendar_root=calendars,run_root=runs,manifest_root=manifests)
            write_ref('REFERENCE_WEEKEND_NOT_SCHEDULED')
            with patch('historical.hikyuu.ingest.prepare_daily_market_supplements.verified_weekend_closure',return_value=True):
                self.assertEqual(plan_day(day,additions,**kwargs)['reason'],'VERIFIED_WEEKEND_CLOSED')
                (runs/('run_'+plan_sha)).mkdir()
                with self.assertRaisesRegex(ValueError,'acknowledgements unavailable'): plan_day(day,additions,**kwargs)
            (runs/('run_'+plan_sha)).rmdir()
            write_ref('REFERENCE_RUN_FAILED')
            with patch('historical.hikyuu.ingest.prepare_daily_market_supplements.verified_weekend_closure',return_value=True):
                with self.assertRaisesRegex(ValueError,'acknowledgements unavailable'): plan_day(day,additions,**kwargs)

    def test_existing_and_future_listings_need_no_original_receipts(self):
        fixture=SupplementCalendarTests(); fixture.setUp()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve()
            plans,calendars,runs,manifests=(root/'plans',root/'calendars',root/'runs',root/'manifests')
            plans.mkdir()
            kwargs=dict(plan_root=plans,calendar_root=calendars,run_root=runs,manifest_root=manifests)
            original=fixture.fixture.old; plan_sha=sha(original)
            (plans/('plan_'+plan_sha+'.json')).write_bytes(original)
            (plans/'reference_2026-11-06.json').write_text(json.dumps(dict(
                schema='terminal-daily-plan-reference-v1',trade_day='2026-11-06',plan_sha256=plan_sha)))
            additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261110)]
            result=plan_day('2026-11-06',additions,plan_root=plans,calendar_root=calendars,
                            run_root=runs,manifest_root=manifests)
            self.assertEqual(result['reason'],'NO_MISSING_LISTED_SECURITIES')
            self.assertFalse(result['production_writes'])
            existing = HOLDINGS[0]
            already_in_plan=[dict(market=existing[-2:],code=existing[:6],
                                  type=11 if existing.endswith('.BJ') else 1,
                                  valid=1,startDate=20260101)]
            with self.assertRaisesRegex(ValueError,'Original daily acknowledgements unavailable'):
                plan_day('2026-11-06',already_in_plan,**kwargs)
            from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher
            ackdir=runs/('run_'+plan_sha)/'hikyuu_terminal_daily_results'
            publisher=SnapshotPublisher(ackdir,plan_sha,'2026-11-06')
            publisher.add(fixture.ack['bundle_sha256'],fixture.ack); publisher.flush()
            self.assertEqual(plan_day('2026-11-06',already_in_plan,**kwargs)['reason'],
                             'NO_MISSING_LISTED_SECURITIES')
            additions[0]['startDate']=20261106
            with self.assertRaisesRegex(ValueError,'acknowledgement'):
                plan_day('2026-11-06',additions,plan_root=plans,calendar_root=calendars,
                         run_root=runs,manifest_root=manifests)

    def test_verified_prior_run_creates_one_replayable_supplement(self):
        fixture=SupplementCalendarTests()
        fixture.setUp()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as folder:
            root=Path(folder).resolve()
            plans, calendars, runs, manifests=(root/'plans',root/'calendars',root/'runs',root/'manifests')
            for path in (plans,calendars,runs): path.mkdir()
            original=fixture.fixture.old
            plan_sha=sha(original)
            (plans/('plan_'+plan_sha+'.json')).write_bytes(original)
            (plans/'reference_2026-11-06.json').write_text(json.dumps(dict(
                schema='terminal-daily-plan-reference-v1',trade_day='2026-11-06',plan_sha256=plan_sha)))
            calendar=fixture.fixture.calendar
            (calendars/('calendar_'+sha(calendar)+'.json')).write_bytes(calendar)
            (calendars/('calendar_'+'0'*64+'.json')).write_text('invalid',encoding='utf-8')
            ackdir=runs/('run_'+plan_sha)/'hikyuu_terminal_daily_results'
            ackdir.mkdir(parents=True)
            # Old, otherwise valid receipts must not hide a newer receipt that
            # actually pins the exchange calendar used by the original run.
            for number in range(32):
                old = dict(fixture.ack, bundle_sha256=f'{number:064x}')
                old.pop('calendar_evidence_sha256')
                (ackdir/(old['bundle_sha256']+'.json')).write_text(json.dumps(old))
            (ackdir/(fixture.ack['bundle_sha256']+'.json')).write_text(json.dumps(fixture.ack))
            additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)]
            kwargs=dict(plan_root=plans,calendar_root=calendars,run_root=runs,manifest_root=manifests)
            with self.assertRaisesRegex(ValueError,'Unpublished discovery'):
                plan_day('2026-11-06',additions,**kwargs,audit_only=True)
            self.assertFalse(manifests.exists())
            first=plan_day('2026-11-06',additions,**kwargs)
            self.assertEqual(first['symbols'],['920085.BJ'])
            self.assertEqual(plan_day('2026-11-06',additions,**kwargs),first)
            self.assertFalse(first['production_writes'])


if __name__=='__main__':
    unittest.main()
