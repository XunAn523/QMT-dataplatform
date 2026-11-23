"""Replay the server's accepted earlier minute ranges through the census seam."""
import builtins
import datetime as dt
import unittest
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import hikyuu_extended_history as history
import hikyuu_minute_gap_release as gaps
from audit_cross_account_availability import BASE_EXPECTED, validate_snapshot, check_table


class MinuteBoundsTests(unittest.TestCase):
    def dates(self,name):
        days={'1MIN':['2021-05-17','2024-03-08'], '5MIN':['2019-03-26','2021-08-05']}
        return {(b'SH',b'000001'):[int(dt.datetime.fromisoformat(day).replace(
            tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) for day in days.get(name,[])]}

    def test_accepted_ranges_flow_through_snapshot_and_full_table_census(self):
        batches=[dict(period=name) for name in ('1MIN','5MIN')]
        original_import=builtins.__import__
        def no_numpy(name,*args,**kwargs):
            if name.split('.')[0]=='numpy':
                raise ModuleNotFoundError('No module named numpy')
            return original_import(name,*args,**kwargs)
        with patch.object(history,'load_release',return_value=None), \
             patch.object(gaps,'load_release',return_value=dict(plan=dict(batches=batches))), \
             patch.object(gaps,'payload_path',side_effect=lambda batch:batch['period']), \
             patch.object(gaps,'decode',side_effect=lambda path,batch:dict.fromkeys(next(iter(self.dates(path).values())))), \
             patch.object(builtins,'__import__',side_effect=no_numpy):
            first=history.first_dates()
        self.assertEqual(first['hku_data.min_k'],'2021-05-17')
        self.assertEqual(first['hku_data.min5_k'],'2019-03-26')
        snapshot=validate_snapshot(dict(expected=BASE_EXPECTED,accepted_through='2026-10-23',first_dates=first))
        for table,earliest in [('hku_data.min_k','2021-05-17'),('hku_data.min5_k','2019-03-26')]:
            rows=[dict(market=m,rows=n,first=(earliest if m=='SH' else '2024-03-07')+' 09:35:00',
                       last='2026-10-23 15:00:00') for m,n in BASE_EXPECTED[table].items()]
            db=Mock(rows=Mock(return_value=rows))
            check_table(db,table,BASE_EXPECTED[table],'2026-10-23',first=snapshot['first_dates'][table])
            rows[1]['first']='2018-01-01 09:35:00'
            with self.assertRaisesRegex(ValueError,'date bounds'):
                check_table(db,table,BASE_EXPECTED[table],'2026-10-23',first=snapshot['first_dates'][table])

    def test_without_accepted_additions_original_bounds_remain(self):
        with patch.object(history,'load_release',return_value=None),patch.object(gaps,'load_release',return_value=None):
            self.assertEqual(set(history.first_dates().values()),{'2024-03-07'})

    def test_corrupt_acceptance_is_not_replaced_with_live_minimum(self):
        with patch.object(history,'load_release',return_value=None),patch.object(gaps,'load_release',side_effect=ValueError('bad receipt')):
            with self.assertRaisesRegex(ValueError,'bad receipt'):
                history.first_dates()


if __name__=='__main__':
    unittest.main()
