import unittest
from historical.hikyuu.ingest.diagnose_minute_amount import diagnose


class AmountDiagnosticTests(unittest.TestCase):
    def test_reports_without_changing_or_filling_bars(self):
        rows = [dict(source_index='20240306093000', volume='10', amount='10000', low='9', high='11'),
                dict(source_index='20240306093100', volume='10', amount='15000', low='9', high='11')]
        result = diagnose(rows)
        self.assertEqual(result['outliers'], 1)
        self.assertEqual(result['hours'], {'09': 1})
        self.assertEqual(result['fits_price_range_by_index_offset']['0'], 1)
        self.assertEqual(rows[1]['amount'], '15000')

    def test_round_lot_interval_consistency_does_not_change_data(self):
        rows = [dict(source_index='20240306112600', volume='48', amount='8124568',
                     low='1680.14', high='1682.7')]
        result = diagnose(rows)
        self.assertEqual(result['outliers'], 1)
        self.assertEqual(result['outliers_compatible_with_nearest_lot'], 1)


if __name__ == '__main__':
    unittest.main()
