from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from historical.hikyuu.ingest.daily_market_calendar import capture_calendar, valid_open
from historical.hikyuu.ingest.daily_market_calendar_bundle import encode, load


class CalendarBundleTests(unittest.TestCase):
    def test_roundtrip_and_tamper_detection(self):
        zone=timezone(timedelta(hours=8))
        api=Mock()
        api.get_trading_calendar.return_value=['20261104']
        api.get_trading_dates.return_value=[int(datetime(2026,11,4,tzinfo=zone).timestamp()*1000)]
        evidence=capture_calendar(api,'2026-11-04',datetime(2026,11,4,16,tzinfo=zone))
        payload=encode(evidence,'a'*64)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            path=Path(tmp)/'calendar.json'
            path.write_bytes(payload)
            read=load(path,hashlib.sha256(payload).hexdigest(),'a'*64,'2026-11-04')
            self.assertTrue(valid_open(read,'BJ','2026-11-04'))
            path.write_bytes(payload+b' ')
            with self.assertRaisesRegex(ValueError,'digest'):
                load(path,hashlib.sha256(payload).hexdigest(),'a'*64,'2026-11-04')
    def test_forged_open_without_valid_dates_is_rejected(self):
        evidence=dict(schema='terminal-daily-calendar-evidence-v1',trade_day='2026-11-04',
                      captured_at='2026-11-04T16:00:00+08:00',start='2026-10-21',
                      markets={m:dict(status='UNCONFIRMED') for m in ('SH','SZ','BJ')},
                      production_writes=False,cache_deleted=False)
        evidence['markets']['BJ']=dict(status='OPEN_CONFIRMED',stable=True,method='get_trading_dates',days=[],count=0)
        with self.assertRaisesRegex(ValueError,'confirmed'):
            encode(evidence,'a'*64)


if __name__ == '__main__':
    unittest.main()
