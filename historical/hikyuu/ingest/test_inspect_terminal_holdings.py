import unittest
from historical.hikyuu.ingest.inspect_terminal_holdings import observation


class InstrumentMetadataTests(unittest.TestCase):
    def test_identity_and_calendar_are_explicit(self):
        value = observation('600519.SH', {'InstrumentID': '600519', 'OpenDate': 20010827})
        self.assertTrue(value['open_date_valid'])
        self.assertTrue(value['identity_matches'])
        invalid = observation('920005.BJ', {'InstrumentID': '830000', 'OpenDate': '20241301'})
        self.assertFalse(invalid['open_date_valid'])
        self.assertFalse(invalid['identity_matches'])

    def test_absence_is_not_a_listing_or_suspension(self):
        self.assertEqual(observation('600519.SH', None)['status'], 'NO_INSTRUMENT_DETAIL')


if __name__ == '__main__':
    unittest.main()
