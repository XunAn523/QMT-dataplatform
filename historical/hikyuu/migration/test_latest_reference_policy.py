import unittest

from classify_weight_changes import keyed
from test_classify_weight_changes import row
from sync_hikyuu_daily_reference_updates import isolated_weights


class LatestPolicyTests(unittest.TestCase):
    def select(self, old, new, persistent=()):
        actual = keyed(old, 'SH')
        source = keyed(new, 'SH')
        missing = [r for k, r in source.items() if k not in actual]
        changed = [r for k, r in source.items() if k in actual and r != actual[k]]
        return isolated_weights(new, missing, changed, actual, persistent, latest=True)

    def test_bulk_price_corrections_ignore_legacy_symbol_hold_and_are_idempotent(self):
        old = [row(code=f'{i:06d}', bonus=100) for i in range(250)]
        new = [dict(r, bonus=200) for r in old]
        desired, inserts, updates, summary = self.select(old, new, {('SH', '000001'): ['PRICE_ACTION']})
        self.assertEqual(len(updates), 250)
        self.assertFalse(inserts)
        self.assertFalse(summary['held_symbols'])
        _, inserts, updates, summary = self.select(list(desired.values()), new)
        self.assertFalse(inserts or updates)

    def test_unique_date_change_is_held_without_insert_or_key_mutation(self):
        desired, inserts, updates, summary = self.select([row()], [row(date=20260930)])
        self.assertEqual(len(desired), 1)
        self.assertIn(('SH', '688316', 20261015), desired)
        self.assertFalse(inserts or updates)

    def test_ambiguous_dates_preserved_while_same_key_price_revision_continues(self):
        old = [row(), row(date=20261016), row(date=20260701, bonus=100)]
        new = [row(date=20260930), row(date=20260701, bonus=200)]
        desired, inserts, updates, summary = self.select(old, new)
        self.assertEqual(len(desired), 3)
        self.assertFalse(inserts)
        self.assertEqual(len(updates), 1)
        self.assertEqual(desired[('SH', '688316', 20260701)]['bonus'], 200)

    def test_invalid_row_does_not_block_another_valid_event(self):
        old = [row(), row(date=20260701, bonus=100)]
        new = [row(freeCount=999), row(date=20260701, bonus=200)]
        desired, _, updates, _ = self.select(old, new)
        self.assertEqual(len(updates), 1)
        self.assertEqual(desired[('SH', '688316', 20261015)], old[0])

    def test_unknown_suogu_stays_held_and_reviewed_correction_survives(self):
        old = [row()]
        desired, _, updates, _ = self.select(old, [row(suogu=.58)])
        self.assertFalse(updates)
        self.assertEqual(list(desired.values()), old)



if __name__ == '__main__':
    unittest.main()
