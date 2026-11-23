"""Large minute targets need a scoped read limit during restart checks."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from import_first_minute_day import MinuteDB
import import_minute_range as worker


class Response:
    def __enter__(self): return self
    def __exit__(self, *_): return False
    def read(self): return b'{"rows": 1}\n'


class Opener:
    def __init__(self): self.urls=[]
    def open(self, request, timeout):
        self.urls.append(request.full_url)
        return Response()


class TargetScanTests(unittest.TestCase):
    def test_only_explicit_minute_target_reads_get_large_limit(self):
        db=MinuteDB(dict(url='http://127.0.0.1:8123',usr='reader',pwd='secret'))
        opener=Opener()
        with patch('urllib.request.build_opener', return_value=opener):
            db.rows('SELECT count() AS rows FROM qmt_history_dev.qmt_kline_1m_raw')
            db.rows('SELECT count() AS rows FROM hku_data.min_k',target_scan=True)
        settings=[parse_qs(urlsplit(url).query) for url in opener.urls]
        self.assertEqual(settings[0]['max_rows_to_read'],['10000000'])
        self.assertEqual(settings[1]['max_rows_to_read'],['3000000000'])
        self.assertEqual(settings[1]['readonly'],['1'])
        with self.assertRaises(ValueError):
            db.rows('SELECT count() AS rows FROM qmt_history_dev.qmt_kline_1m_raw',
                    target_scan=True)
        with self.assertRaises(ValueError):
            db.request('INSERT INTO hku_data.min_k VALUES (...)',
                       write=True,target_scan=True)

    def test_custom_row_limit_is_bounded_and_explicit(self):
        db=MinuteDB(dict(url='http://127.0.0.1:8123',usr='reader',pwd='secret'))
        opener=Opener()
        with patch('urllib.request.build_opener', return_value=opener):
            db.rows('SELECT count() AS rows FROM qmt_history_dev.qmt_kline_1d_raw',
                    max_rows_to_read=50000000)
            db.request('INSERT INTO hku_data.day_k_restore_20261016 SELECT 1',
                       write=True,query_id='bounded-source-test',
                       max_rows_to_read=50000000)
        settings=[parse_qs(urlsplit(url).query) for url in opener.urls]
        self.assertEqual([item['max_rows_to_read'] for item in settings],
                         [['50000000'], ['50000000']])
        self.assertEqual(settings[1]['query_id'],['bounded-source-test'])
        self.assertEqual(settings[1]['async_insert'],['0'])
        for invalid in (0, 10000000, 50000001, True, '50000000'):
            with self.assertRaises(ValueError):
                db.rows('SELECT 1',max_rows_to_read=invalid)
        with self.assertRaises(ValueError):
            db.rows('SELECT count() AS rows FROM hku_data.min_k',
                    target_scan=True,max_rows_to_read=50000000)

    def test_first_day_gate_uses_target_scan_and_still_checks_exact_counts(self):
        class DB:
            def __init__(self): self.calls=[]
            def rows(self,sql,**kwargs):
                self.calls.append((sql,kwargs))
                return [{'rows': 1254405 if 'min_k' in sql else 252048}]
        with TemporaryDirectory() as directory:
            root=Path(directory)
            for period,rows in worker.FIRST.items():
                receipt=root/'minute_production'/period/'2024-03-07'/'completed.json'
                receipt.parent.mkdir(parents=True)
                receipt.write_text(json.dumps(dict(status='IMPORTED_AND_VERIFIED',
                                                  source_rows=rows)))
            db=DB()
            with patch.object(worker,'BASE',root): worker.first_day_gate(db)
            self.assertEqual(len(db.calls),2)
            self.assertTrue(all(kwargs=={'target_scan': True} for _,kwargs in db.calls))


if __name__=='__main__': unittest.main()
