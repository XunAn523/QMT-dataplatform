import unittest

from historical.hikyuu.ingest.market_daily_capabilities import identify_periods


class CapabilityTests(unittest.TestCase):
    def test_xtdata_dict_entries_extract_name_and_preserve_unverified_status(self):
        rows = identify_periods([{'name': '1m', 'desc': 'K line'},
                                 {'name': '60m', 'desc': 'K line'},
                                 {'name': '2h', 'desc': 'K line'},
                                 {'name': '120m', 'desc': 'K line'},
                                 {'name': '1hy', 'desc': 'K line'}])
        items = {r['table']: r for r in rows}
        self.assertEqual(items['hour2_k']['advertised'], ['2h', '120m'])
        self.assertEqual(items['min60_k']['advertised'], ['60m'])
        self.assertEqual(items['halfyear_k']['status'], 'ADVERTISED_NOT_VALIDATED')
        self.assertEqual(items['min5_k']['status'], 'NOT_ADVERTISED_NEEDS_REVIEW')

    def test_malformed_or_duplicate_names_are_not_silently_interpreted(self):
        for response in ({'name': '1m'}, [{'desc': 'K line'}], ['1m', '1m'], [None]):
            with self.assertRaises(ValueError):
                identify_periods(response)


if __name__ == '__main__':
    unittest.main()
