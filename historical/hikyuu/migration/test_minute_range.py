"""Recovery and no-source boundaries for continuous minute imports."""
import json
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import import_minute_range as worker


class FakeDB:
    def __init__(self, values): self.values=values
    def rows(self, sql):
        period=next(p for p,table in [('1d','qmt_kline_1d_raw'),('1m','qmt_kline_1m_raw'),('5m','qmt_kline_5m_raw')]
                    if table in sql)
        day=sql.split("trade_date=toDate('")[1].split("'")[0]
        return [{'rows':self.values.get((day,period),0)}]


class MinuteRangeTests(unittest.TestCase):
    @staticmethod
    def save_json(path, data):
        path.write_text(json.dumps(data))

    def test_range_bounds(self):
        self.assertEqual(worker.dates('2024-03-08','2024-03-09'),['2024-03-08','2024-03-09'])
        for start,end in [('2024-03-07','2024-03-08'),('2024-03-09','2024-03-08')]:
            with self.assertRaises(ValueError): worker.dates(start,end)

    def test_no_source_day_is_only_skipped_when_both_minutes_are_empty(self):
        with TemporaryDirectory(dir=Path(__file__).parent) as directory, patch.object(worker,'first_day_gate'), patch.object(worker,'durable_json',self.save_json):
            with patch.object(worker,'process',return_value=dict(status='IMPORTED_AND_VERIFIED',
                      source_rows=3,insert_sent_this_run=True)) as imported:
                values={('2024-03-11','1d'):3}
                with redirect_stdout(io.StringIO()):
                    worker.run(FakeDB(values),{},['2024-03-10','2024-03-11'],Path(directory))
            report=json.loads((Path(directory)/'progress.json').read_text())
            self.assertEqual(report['status'],'RANGE_FINISHED')
            self.assertEqual(report['no_source_dates'],['2024-03-10'])
            self.assertEqual(report['completed_pairs'],2)
            self.assertEqual(imported.call_count,2)

    def test_minute_without_daily_source_stops(self):
        with TemporaryDirectory(dir=Path(__file__).parent) as directory, patch.object(worker,'first_day_gate'), patch.object(worker,'durable_json',self.save_json):
            values={('2024-03-10','1m'):1}
            with self.assertRaisesRegex(ValueError,'without published daily'), redirect_stdout(io.StringIO()):
                worker.run(FakeDB(values),{},['2024-03-10'],Path(directory))
            report=json.loads((Path(directory)/'progress.json').read_text())
            self.assertEqual(report['status'],'RANGE_STOPPED')
            self.assertEqual(report['stopped_at']['date'],'2024-03-10')


if __name__=='__main__': unittest.main()
