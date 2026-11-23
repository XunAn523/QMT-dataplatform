"""Fund acceptance must add funds without reclassifying historical equities."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import hikyuu_fund_release as target


def fixture():
    identities = []
    for market, count, start in (('SH',1121,500000),('SZ',1030,150000)):
        for index in range(count):
            identities.append(dict(market=market, code=str(start+index), name='fund',
                                   state='MATCHED', target_type=4+(index%2), classified_type=4+(index%2),
                                   target_start_date=20261015))
    missing = [('SH','526090'),('SH','562420'),('SZ','158051'),('SZ','158052'),('SZ','158055'),
               ('SZ','158062'),('SZ','158067'),('SZ','158072'),('SZ','159047'),('SZ','159089')]
    identities.extend(dict(market=m,code=c,name='new',state='MISSING_TARGET',
                           target_type=None,classified_type=5,target_start_date=None) for m,c in missing)
    identities.sort(key=lambda row:(row['market'],row['code']))
    before = [dict(market=row['market'],code=row['code'],name=row['name'],type=row['target_type'],
                   valid=1,startDate=row['target_start_date'],endDate=99999999)
              for row in identities if row['state']=='MATCHED']
    additions = [dict(market=m,code=c,name='new',type=5,valid=1,startDate=20261016,endDate=99999999)
                 for m,c in missing if (m,c) not in target.HELD]
    changes = [dict(market=row['market'],code=row['code'],current_startDate=20261015,
                    proposed_startDate=20240307) for row in before[:1027]]
    after = {(row['market'],row['code']):dict(row) for row in before}
    for row in changes:
        after[(row['market'],row['code'])]['startDate']=row['proposed_startDate']
    for row in additions:
        after[(row['market'],row['code'])]=dict(row)
    allowed = [row for row in identities if (row['market'],row['code']) not in target.HELD]
    periods = []
    for name, table in target.PERIOD_TABLES.items():
        groups, batches = {}, []
        for market in target.MARKETS:
            selected = [dict(market=row['market'],code=row['code']) for row in allowed if row['market']==market]
            count = len(selected)
            digest = dict(rows=count,bytes=count*(44 if name=='DAY' else 46),
                          sha256='a'*64 if count else hashlib.sha256(b'').hexdigest())
            groups[market]=digest
            if selected:
                batches.append(dict(market=market,identities=selected,file='batches/'+name.lower()+'-'+market+'.rowbinary',**digest))
        periods.append(dict(name=name,target_table=table,stage_table=table+'_stage',batches=batches,market_rowbinary=groups))
    imported = dict(identities=identities,metadata_candidates=additions,metadata_date_adjustments=changes,
                    periods=[dict(name=row['name'],stage_table=row['stage_table']) for row in periods],
                    schema={'tables':[dict(name=table,uuid='uuid-'+table) for table in target.PERIOD_TABLES.values()]})
    plan = dict(import_plan_sha256=target.IMPORT_PLAN_SHA256,source_policy=target.POLICY,
                local_kline_aggregation_allowed=False,completed_through='2026-10-20',identities=allowed,
                held_metadata=[dict(market=m,code=c) for m,c in sorted(target.HELD)],
                metadata_candidates=additions,metadata_date_adjustments=changes,metadata_before=before,
                metadata_after=[after[key] for key in sorted(after)],periods=periods)
    receipt = dict(status=target.SUCCESS,import_plan_sha256=target.IMPORT_PLAN_SHA256,source_policy=target.POLICY,
                   completed_through='2026-10-20',protected_fingerprints_unchanged=True,
                   market_watermark_unchanged=True,client_sample_rows=48,funds=2159,
                   metadata_added=8,metadata_dates_aligned=1027,
                   live_uuids={row['name']:row['uuid'] for row in imported['schema']['tables']},
                   periods={row['name']:row['market_rowbinary'] for row in periods})
    return copy.deepcopy(imported),copy.deepcopy(plan),copy.deepcopy(receipt)


class FundReleaseTests(unittest.TestCase):
    def test_full_reviewed_contract_and_independent_fund_totals(self):
        imported, plan, receipt = fixture()
        with mock.patch.object(target,'ROOT',Path.cwd()):
            periods = target.validate_publication(plan,receipt,imported)
        base={'hku_base.stock':{'BJ':1,'SH':2,'SZ':3},'hku_data.day_k':{'BJ':10,'SH':20,'SZ':30}}
        result=target.apply_fund_expectations(base,dict(plan=plan,periods=periods))
        self.assertEqual(base['hku_base.stock']['SH'],2)
        self.assertEqual(result['hku_base.stock'],{'BJ':1,'SH':4,'SZ':9})
        self.assertEqual(result['hku_data.day_k'],{'BJ':10,'SH':1143,'SZ':1066})

    def test_missing_overlap_unreviewed_metadata_and_changed_table_are_rejected(self):
        for change in ('missing','overlap','metadata','uuid','unfinished'):
            imported, plan, receipt = fixture()
            if change=='missing':
                plan['identities'].pop()
            elif change=='overlap':
                plan['periods'][0]['batches'][0]['identities'].append(plan['periods'][0]['batches'][0]['identities'][0])
            elif change=='metadata':
                plan['metadata_after'][0]['name']='changed'
            elif change=='uuid':
                receipt['live_uuids']['day_k']='changed'
            else:
                receipt['status']='PARTIAL'
            with self.subTest(change=change),self.assertRaises(ValueError):
                target.validate_publication(plan,receipt,imported)

    def test_expected_totals_load_without_reading_gigabytes_of_batches(self):
        imported,plan,receipt=fixture()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            (root/'plan.json').write_text(json.dumps(imported),encoding='utf-8')
            digest=target.sha256_file(root/'plan.json')
            plan['import_plan_sha256']=receipt['import_plan_sha256']=digest
            (root/'publication-plan.json').write_text(json.dumps(plan),encoding='utf-8')
            receipt['publication_plan_sha256']=target.sha256_file(root/'publication-plan.json')
            (root/'publish.json').write_text(json.dumps(receipt),encoding='utf-8')
            with mock.patch.object(target,'ROOT',root),mock.patch.object(target,'IMPORT_PLAN_SHA256',digest):
                loaded=target.load_fund_release(True)
                self.assertEqual(len(loaded['plan']['identities']),2159)
                # No .rowbinary file exists: expectation loading checks the receipt contract only.
                self.assertFalse(list(root.glob('**/*.rowbinary')))
                receipt['client_sample_rows']=0
                (root/'publish.json').write_text(json.dumps(receipt),encoding='utf-8')
                with self.assertRaises(ValueError):
                    target.load_fund_release(True)

    def test_no_receipt_preserves_previous_expectations(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory,mock.patch.object(target,'ROOT',Path(directory)):
            self.assertIsNone(target.load_fund_release())
            with self.assertRaises(ValueError):
                target.load_fund_release(True)
        base={'hku_data.day_k':{'SH':1}}
        self.assertIs(target.apply_fund_expectations(base,None),base)

    def test_all_ten_payloads_and_formal_uuids_are_verified(self):
        imported,plan,receipt=fixture()
        release=dict(plan=plan,receipt=receipt,periods={row['name']:row for row in plan['periods']})
        db=SimpleNamespace(rows=lambda sql:[dict(name=name,uuid=value) for name,value in receipt['live_uuids'].items()])
        def query(_db,sql):
            self.assertTrue(sql.startswith('SELECT '))
            self.assertNotIn("('SZ','159047')",sql)
            self.assertNotIn("('SZ','159089')",sql)
            name=next(name for name,item in release['periods'].items() if 'FROM hku_data.'+item['target_table']+' ' in sql)
            market='SH' if "('SH'," in sql else 'SZ'
            return {key:release['periods'][name]['market_rowbinary'][market][key] for key in ('bytes','sha256')}
        with mock.patch.object(target,'rowbinary_query',side_effect=query) as reader:
            totals=target.verify_fund_targets(db,release)
            self.assertEqual(len(totals),10)
            self.assertEqual(reader.call_count,20)
        with mock.patch.object(target,'rowbinary_query',return_value=dict(bytes=1,sha256='changed')):
            with self.assertRaisesRegex(ValueError,'payload differs'):
                target.verify_fund_targets(db,release)

    def test_daily_deltas_do_not_change_historical_hash_windows_or_equity_expectations(self):
        from hikyuu_fund_daily_source import baseline_edge
        imported,plan,receipt=fixture()
        release=dict(plan=plan,receipt=receipt,periods={row['name']:row for row in plan['periods']})
        progress=dict(entries=[object()],totals={name:{'BJ':0,'SH':2,'SZ':3} for name in release['periods']})
        db=SimpleNamespace(rows=lambda sql:[dict(name=name,uuid=value) for name,value in receipt['live_uuids'].items()])
        def query(_db,sql):
            name=next(name for name,item in release['periods'].items() if 'FROM hku_data.'+item['target_table']+' ' in sql)
            self.assertIn("AND date<toDateTime('"+baseline_edge(name).isoformat()+" 00:00:00')",sql)
            market='SH' if "('SH'," in sql else 'SZ'
            return {key:release['periods'][name]['market_rowbinary'][market][key] for key in ('bytes','sha256')}
        with mock.patch('hikyuu_fund_daily.accepted',return_value=progress), \
                mock.patch('hikyuu_fund_daily.verify_targets') as daily, \
                mock.patch.object(target,'rowbinary_query',side_effect=query):
            rows=target.verify_fund_targets(db,release)
            self.assertEqual(rows['WEEK'],2159+5)
            daily.assert_called_once_with(db,release,progress=progress)
            base={'hku_data.day_k':{'BJ':10,'SH':20,'SZ':30}}
            result=target.apply_fund_expectations(base,release)
            baseline=release['periods']['DAY']['market_rowbinary']
            self.assertEqual(result['hku_data.day_k'],{'BJ':10,'SH':22+baseline['SH']['rows'],
                                                     'SZ':33+baseline['SZ']['rows']})
            self.assertEqual(base['hku_data.day_k'],{'BJ':10,'SH':20,'SZ':30})


if __name__=='__main__':
    unittest.main()
