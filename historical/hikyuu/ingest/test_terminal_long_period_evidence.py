from datetime import date
import unittest

from historical.hikyuu.ingest.terminal_long_period_evidence import classify_label, natural_period_end


class LongPeriodEvidenceTests(unittest.TestCase):
    def test_observed_future_labels_are_classified_without_approval(self):
        day = date(2026, 11, 3)
        for period, label in [('1w', '20261108'), ('1mon', '20261130'), ('1q', '20261231'),
                              ('1hy', '20261231'), ('1y', '20261231')]:
            result = classify_label(period, label, day)
            self.assertEqual(result['classification'], 'CURRENT_PERIOD_END_AFTER_ASOF_NEEDS_CLIENT_PROOF')
            self.assertFalse(result['import_approved'])
            self.assertFalse(result['source_values_verified'])

    def test_preceding_period_and_unexpected_labels_are_distinguished(self):
        day = date(2026, 11, 3)
        self.assertEqual(classify_label('1w', '20261101', day)['classification'], 'CALENDAR_END_NOT_AFTER_ASOF')
        self.assertEqual(classify_label('1w', '20261106', day)['classification'], 'NON_CALENDAR_END_NEEDS_REVIEW')
        self.assertEqual(classify_label('1mon', '20261231', day)['classification'], 'LATER_PERIOD_NEEDS_REVIEW')

    def test_leap_and_half_year_boundaries(self):
        self.assertEqual(natural_period_end('1mon', date(2024, 2, 1)), date(2024, 2, 29))
        self.assertEqual(natural_period_end('1hy', date(2024, 6, 30)), date(2024, 6, 30))
        self.assertEqual(natural_period_end('1hy', date(2024, 7, 1)), date(2024, 12, 31))

    def test_invalid_input_does_not_create_a_label(self):
        for label in ('20261131', '2026-11-08', 'notadate'):
            with self.assertRaises(ValueError):
                classify_label('1w', label, date(2026, 11, 3))
        with self.assertRaises(ValueError):
            classify_label('2h', '20261108', date(2026, 11, 3))


if __name__ == '__main__':
    unittest.main()
