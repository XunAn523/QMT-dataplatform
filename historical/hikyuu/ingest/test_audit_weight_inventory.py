import unittest
from historical.hikyuu.ingest.audit_weight_inventory import FIELDS, classify, issues, select_samples, stream_rows


class WeightAuditTests(unittest.TestCase):
    def row(self, **changes):
        row = dict.fromkeys(FIELDS, 0)
        row.update(market='SH', code='600000', date=20200723)
        row.update(changes)
        return row

    def test_cash_and_combined_classification(self):
        self.assertEqual(classify(self.row()), ['capital_only'])
        self.assertEqual(classify(self.row(bonus=6000)), ['cash'])
        self.assertEqual(classify(self.row(bonus=6000, countAsGift=30000)), ['cash', 'gift', 'combined'])

    def test_invalid_records_and_review_flags(self):
        flags = issues(self.row(date=20200230, bonus=float('nan'), totalCount=1, freeCount=2), None, 20261031)
        self.assertIn('invalid_date', flags)
        self.assertIn('nonfinite_bonus', flags)
        self.assertIn('missing_stock', flags)
        self.assertIn('free_exceeds_total_review', flags)
        self.assertEqual(issues(self.row(bonus=6000), {}, 20261031), [])

    def test_selection_diversifies_symbols_and_strata(self):
        pool = [dict(market='SH', code=code, date=20200723, labels=['cash'], strata=strata)
                for code, strata in [('600000', ['SH/cash']), ('600000', ['SH/rights']),
                                     ('600001', ['SH/rights']), ('600002', ['SH/cash'])]]
        selected, covered = select_samples(pool, 2)
        self.assertEqual(len({r['code'] for r in selected}), 2)
        self.assertEqual(covered, {'SH/cash', 'SH/rights'})

    def test_mutation_rejected_before_network(self):
        with self.assertRaises(ValueError):
            list(stream_rows({}, 'DELETE FROM hku_base.stkweight'))


if __name__ == '__main__':
    unittest.main()
