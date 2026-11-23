import datetime as dt
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import probe_hikyuu_detail_same_day as p


class SameDayTests(unittest.TestCase):
    def test_date_and_time_gate_runs_before_network(self):
        with tempfile.TemporaryDirectory() as folder:
            now=dt.datetime(2026,10,28,15,29,tzinfo=ZoneInfo('Asia/Shanghai'))
            with patch.object(p,'capture') as capture:
                with self.assertRaisesRegex(ValueError,'at or after 15:30'):
                    p.run(dt.date(2026,10,28),Path(folder),object(),now=now)
                capture.assert_not_called()
            with self.assertRaises(ValueError):
                p.run(dt.date(2026,10,27),Path(folder),object(),now=now.replace(hour=16))

    def test_snapshot_preserves_uncertain_flags_and_no_db(self):
        receipt=dict(day_reference_status='MISSING_OR_MULTIPLE_REVIEW',datasets={
            'TIMELINE':dict(status='EMPTY',flags=['EMPTY_CONFIRMED_NOT_CLASSIFIED'],shape={'rows':0}),
            'TRANSACTION':dict(status='EMPTY',flags=['EMPTY_CONFIRMED_NOT_CLASSIFIED'],shape={'rows':0})})
        with tempfile.TemporaryDirectory() as folder,patch.object(p,'capture',return_value=(receipt,False)):
            result=p.run(dt.date(2026,10,28),Path(folder),object(),now=dt.datetime(2026,10,28,15,31,tzinfo=ZoneInfo('Asia/Shanghai')))
            self.assertEqual(result['status'],'TDX_DETAIL_SAME_DAY_SAMPLED_NO_WRITES')
            self.assertFalse(result['production_writes'])
            self.assertEqual(len(result['samples']),8)
            self.assertIn('EMPTY_CONFIRMED_NOT_CLASSIFIED',result['samples'][0]['datasets']['TIMELINE']['flags'])
            self.assertIsNone(result['comparison'])

    def test_failed_source_is_not_success(self):
        with tempfile.TemporaryDirectory() as folder,patch.object(p,'capture',side_effect=ConnectionError('credentials never printed')):
            result=p.run(dt.date(2026,10,28),Path(folder),object(),now=dt.datetime(2026,10,28,15,31,tzinfo=ZoneInfo('Asia/Shanghai')))
            self.assertEqual(result['status'],'TDX_DETAIL_SAME_DAY_INCOMPLETE_NO_WRITES')
            self.assertEqual(len(result['errors']),8)
            self.assertNotIn('credentials',str(result))

    def test_comparison_requires_10_minutes_and_does_not_hide_differences(self):
        sha='a'*64
        payload=dict(TIMELINE=[{'price':1,'vol':1}],TRANSACTION=[{'price':1,'vol':1}],DAY_reference=[{'close':1}])
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            one,two=root/'one',root/'two'
            one.mkdir(); two.mkdir()
            p.save(one/'report.json',dict(status='TDX_DETAIL_SAME_DAY_SAMPLED_NO_WRITES',day=20261028,
                                          plan_sha256=sha,errors=[],started_at='2026-10-28T15:30:00+08:00'))
            p.save(two/'report.json',dict(errors=[],started_at='2026-10-28T15:35:00+08:00'))
            with self.assertRaisesRegex(ValueError,'ten minutes'): p.compare_runs(one,two,20261028,sha)
            p.save(two/'report.json',dict(errors=[],started_at='2026-10-28T15:45:00+08:00'))
            def receipt(path,*args):
                identity=path.parent.name
                kind=next(k for k,m,c in p.SAMPLES if m+c==identity)
                changed={**payload,'TRANSACTION':[]} if path.is_relative_to(two) and identity=='SH600030' else payload
                return dict(kind=kind),changed
            with patch.object(p,'verify_receipt',side_effect=receipt):
                result=p.compare_runs(one,two,20261028,sha)
                self.assertEqual(result['unchanged_samples'],7)
                self.assertFalse(result['samples'][0]['transaction_equal'])


if __name__=='__main__': unittest.main()
