from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.rehearse_daily_periods import PERIOD_TABLE, prepare_candidates, load_evidence, assess_client, synthetic_week_update
from historical.hikyuu.ingest.test_upload_daily_period_evidence import PeriodEvidenceUploadTests
from historical.hikyuu.ingest.upload_daily_period_evidence import evidence_files


def row_for(stamp):
    fmt = '%Y%m%d%H%M%S' if len(stamp) == 14 else '%Y%m%d'
    ts = int(datetime.strptime(stamp, fmt).replace(tzinfo=timezone(timedelta(hours=8))).timestamp()*1000)
    return dict(source_index=stamp, time=str(ts)+'.0', open='12.17', high='12.44',
                low='12.03', close='12.14', volume='123.0', amount='121700.0')


class DailyPeriodRehearsalTests(unittest.TestCase):
    def source(self):
        files, source, opened = {}, {}, {}
        long_labels = {'1w':'20261108', '1mon':'20261130', '1q':'20261231', '1hy':'20261231', '1y':'20261231'}
        for period in PERIOD_TABLE:
            if period in long_labels:
                row = row_for(long_labels[period])
                opened[period] = dict(status='DATA',last_index=row['source_index'],
                                      last_values={key:value for key,value in row.items() if key != 'source_index'})
                continue
            row = row_for('20261103' if period == '1d' else '20261103150000')
            text = ','.join(row)+'\n'+','.join(row.values())+'\n'
            raw = text.encode()
            name=period+'-20261103.csv'
            files[name]=raw
            source[period]=dict(views=[{},dict(end='20261103',status='DATA',sha256=hashlib.sha256(raw).hexdigest())])
        return files, source, opened

    def test_all_periods_preserve_source_volume_and_future_period_end(self):
        files, source, opened = self.source()
        rows, evidence = prepare_candidates(files, source, opened)
        self.assertEqual(len(rows), 12)
        self.assertTrue(all(values[0]['volume']==123000 for values in rows.values()))
        self.assertTrue(all(item['encoding_loss_rows']==0 for item in evidence.values()))
        last = datetime.fromtimestamp(rows['week_k'][0]['date'],timezone(timedelta(hours=8)))
        self.assertEqual(last.strftime('%Y%m%d'),'20261108')

    def test_timestamp_mismatch_becomes_single_period_review(self):
        files, source, opened = self.source()
        opened['1w']['last_values']['time'] = '1'
        rows, evidence = prepare_candidates(files, source, opened)
        self.assertEqual(len(rows), 11)
        self.assertEqual(evidence['week_k']['status'], 'SOURCE_REVIEW_REQUIRED')
        self.assertIn('Index/time mismatch', evidence['week_k']['error'])

    def test_transfer_bundle_verifies_every_file_before_rehearsal(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            source, inspect = PeriodEvidenceUploadTests().fixture(root)
            files = evidence_files(source, inspect)
            dest = root/'delivered'
            dest.mkdir()
            for name, content in files.items(): (dest/name).write_bytes(content)
            digest = hashlib.sha256(files['bundle.json']).hexdigest()
            loaded, src, opened = load_evidence(dest,digest)
            self.assertEqual(len(loaded),30)
            (dest/'1m-20261103.csv').write_bytes(b'tampered')
            with self.assertRaisesRegex(ValueError,'mismatch'):
                load_evidence(dest,digest)

    def test_index_query_success_does_not_erase_asof_gap(self):
        rows = [dict(date=1794096000)]
        actual = dict(broad=[dict(marker='broad')], asof=[], latest_index=[dict(marker='latest')])
        with patch('historical.hikyuu.ingest.rehearse_daily_periods.compare_client'):
            result = assess_client('week_k', rows, actual)
        self.assertEqual(result['client_status'], 'BROAD_QUERY_MATCH')
        self.assertEqual(result['latest_index_status'], 'LATEST_INDEX_QUERY_MATCH')
        self.assertEqual(result['asof_rows'], 0)

    def test_index_query_failure_is_not_reported_as_success(self):
        rows = [dict(date=1794096000)]
        actual = dict(broad=[], asof=[], latest_index_error=dict(error_type='TypeError'))
        with patch('historical.hikyuu.ingest.rehearse_daily_periods.compare_client', side_effect=ValueError('mismatch')):
            result = assess_client('week_k', rows, actual)
        self.assertEqual(result['client_status'], 'BROAD_QUERY_MISMATCH')
        self.assertEqual(result['latest_index_status'], 'QUERY_ERROR')

    def test_synthetic_update_is_guarded_same_key_and_replay_is_idempotent(self):
        files, source, opened = self.source()
        rows, _ = prepare_candidates(files, source, opened)
        original = rows['week_k'][0]
        class Scratch:
            def __init__(self):
                self.current = dict(original)
                self.statements = []
            def rows(self, sql):
                return [dict(self.current)]
            def query(self, sql):
                self.statements.append(sql)
                if self.current['volume'] == original['volume']:
                    self.current['volume'] += 1000
        db = Scratch()
        evidence, modified = synthetic_week_update(db, [original])
        self.assertEqual(evidence['status'], 'SYNTHETIC_SAME_KEY_UPDATE_AND_REPLAY_PASSED')
        self.assertFalse(evidence['production_writes'])
        self.assertEqual(modified['date'], original['date'])
        self.assertEqual(modified['volume'], original['volume'] + 1000)
        self.assertEqual(len(db.statements), 2)
        self.assertIn('SETTINGS mutations_sync=2', db.statements[0])
        self.assertIn('volume='+str(original['volume']), db.statements[0])

    def test_synthetic_update_refuses_changed_scratch_before_state(self):
        files, source, opened = self.source()
        rows, _ = prepare_candidates(files, source, opened)
        db = type('Scratch', (), {'rows':lambda self, sql: [], 'query':lambda self, sql: None})()
        with self.assertRaisesRegex(ValueError, 'before state'):
            synthetic_week_update(db, rows['week_k'])


if __name__ == '__main__':
    unittest.main()
