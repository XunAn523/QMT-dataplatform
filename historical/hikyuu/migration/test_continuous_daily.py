import ast
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from import_daily_range import dates
from persistent_daily_client import DailyClient, WORKER

FAKE_WORKER = r'''
import json,sys
from pathlib import Path
config=json.loads(sys.stdin.readline())
print('HKU_BATCH_RPC '+json.dumps(dict(status='READY')),flush=True)
for line in sys.stdin:
    request=json.loads(line)
    Path(request['out'],'client-rows.json').write_text(json.dumps([dict(start=request['start'],end=request['end'])]))
    print('HKU_BATCH_RPC '+json.dumps(dict(status='DONE',out=request['out'])),flush=True)
'''


class ContinuousTests(unittest.TestCase):
    def test_full_range_requires_explicit_continuous_mode(self):
        with self.assertRaises(ValueError): dates('2024-03-22','2026-10-09')
        days=dates('2024-03-22','2026-10-09',True)
        self.assertEqual(days[0],'2024-03-22')
        self.assertEqual(days[-1],'2026-10-09')
        self.assertEqual(len(days),len(set(days)))
        with self.assertRaises(ValueError): dates('2024-03-06','2026-10-09',True)

    def test_one_reader_serves_multiple_dates_without_restart(self):
        with tempfile.TemporaryDirectory() as directory, patch('persistent_daily_client.WORKER',FAKE_WORKER):
            root=Path(directory)
            reader=DailyClient(sys.executable,dict(usr='test',pwd='test-secret'),'127.0.0.1',
                               [dict(market='SH',code='600000')],root)
            pid=reader.process.pid
            try:
                for start,end in [(202403220000,202403230000),(202403250000,202403260000)]:
                    out=root/str(start);out.mkdir()
                    reader.validate_symbols([dict(market='SH',code='600000')])
                    reader.read(dict(out=str(out),symbols=[['SH','600000']],start=start,end=end))
                    self.assertEqual(json.loads((out/'client-rows.json').read_text()),[dict(start=start,end=end)])
                    self.assertEqual(reader.process.pid,pid)
                with self.assertRaises(ValueError): reader.validate_symbols([dict(market='BJ',code='920001')])
            finally: reader.close()
            self.assertIsNotNone(reader.process.returncode)
            self.assertNotIn('test-secret',(root/'persistent-client.log').read_text())

    def test_real_worker_syntax(self):
        ast.parse(WORKER)


if __name__=='__main__': unittest.main()
