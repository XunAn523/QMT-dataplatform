import unittest
from reviewed_weight_rules import correct, require_effective
from sync_hikyuu_daily_reference_updates import weight_update_sql, insert_json
from unittest.mock import Mock


class RuleTests(unittest.TestCase):
    def row(self):
        return dict(market='SZ', code='000523', date=20051230, suogu=.5799999833106995,
                    countAsGift=0, countForSell=0, priceForSell=0, bonus=0,
                    countOfIncreasement=0, totalCount=17258.1796875, freeCount=9418.669921875)

    def test_only_reviewed_field_changes_and_idempotent(self):
        original = self.row()
        fixed = correct(original)
        self.assertEqual(fixed, dict(original, suogu=0))
        self.assertNotEqual(original, fixed)
        self.assertEqual(correct(fixed), fixed)

    def test_new_values_or_mixed_actions_are_not_silently_corrected(self):
        for row in (dict(self.row(), suogu=.6), dict(self.row(), bonus=1)):
            with self.assertRaises(ValueError):
                correct(row)

    def test_additional_reviewed_corrections_are_exact_and_idempotent(self):
        for code, date, old in (('600861', 20060609, .6269999742507935),
                                ('600351', 20060216, .6499999761581421)):
            with self.subTest(code=code):
                row = dict(self.row(), market='SH', code=code, date=date, suogu=old)
                fixed = correct(row)
                self.assertEqual(fixed, dict(row, suogu=0))
                self.assertEqual(correct(fixed), fixed)
                with self.assertRaises(ValueError):
                    correct(dict(row, suogu=.5))

    def test_unknown_existing_rows_preserved_but_new_deltas_blocked(self):
        row = dict(self.row(), code='000524')
        self.assertEqual(correct(row), row)
        require_effective(row)
        with self.assertRaisesRegex(ValueError, 'Unreviewed'):
            require_effective(row, delta=True)

    def test_publication_cannot_bypass_reviewed_correction(self):
        row = self.row()
        with self.assertRaisesRegex(ValueError, 'Uncorrected'):
            weight_update_sql(row)
        db = Mock()
        with self.assertRaisesRegex(ValueError, 'Uncorrected'):
            insert_json(db, 'stkweight', list(row), [row], 'test')
        db.request.assert_not_called()
        self.assertIn('suogu=0.0', weight_update_sql(correct(row)))


if __name__ == '__main__':
    unittest.main()
