import unittest

from historical.hikyuu.ingest.recent_market_downloads import available


class RecentDownloadTests(unittest.TestCase):
    def test_failed_hour_download_holds_hour_periods_not_daily_or_one_minute(self):
        report = dict(downloads=[dict(period=period, status='REQUEST_FAILED' if period == '1h' else 'REQUEST_RETURNED')
                                 for period in ('1m', '5m', '1h', '1d')])
        self.assertTrue(available(report, 'min_k'))
        self.assertTrue(available(report, 'day_k'))
        self.assertTrue(available(report, 'min15_k'))
        self.assertFalse(available(report, 'min60_k'))
        self.assertFalse(available(report, 'hour2_k'))

    def test_duplicate_download_inventory_never_passes(self):
        report = dict(downloads=[dict(period='1d', status='REQUEST_RETURNED')] * 4)
        self.assertFalse(available(report, 'day_k'))


if __name__ == '__main__':
    unittest.main()
