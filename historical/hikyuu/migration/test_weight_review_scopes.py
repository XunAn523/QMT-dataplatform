import unittest
from test_classify_weight_changes import row
from classify_weight_changes import keyed, classify
from sync_hikyuu_daily_reference_updates import isolated_weights
import weight_review_scopes as scopes
import weight_review_ledger as ledger


class ScopeTests(unittest.TestCase):
    def select(self, source, target, persistent=None):
        sm, tm = keyed(source, 'SH'), keyed(target, 'SH')
        missing = [sm[k] for k in sorted(sm.keys() - tm.keys())]
        changed = [sm[k] for k in sorted(sm.keys() & tm.keys()) if sm[k] != tm[k]]
        return isolated_weights(source, missing, changed, tm, persistent or {}, scoped=True)

    def test_date_conflict_preserved_while_new_dividend_uses_existing_capital(self):
        old = row()
        new_dividend = row(date=20261102, bonus=1050, totalCount=900, freeCount=800)
        desired, inserts, updates, result = self.select([row(date=20260930), new_dividend], [old])
        self.assertEqual(inserts, [row(date=20261102, bonus=1050)])
        self.assertEqual(updates, [])
        self.assertIn(('SH', '688316', 20261015), desired)
        self.assertNotIn(('SH', '688316', 20260930), desired)
        self.assertEqual(result['price_held_symbols'], [])
        self.assertEqual(result['capital_held_symbols'], [['SH', '688316']])
        self.assertEqual(result['capital_preserving_projections'][0]['capital_from_key'], ['SH', '688316', 20261015])

    def test_missing_capital_record_does_not_erase_dividend_or_change_capital(self):
        old_cap = row(totalCount=99)
        old_div = row(date=20261020, totalCount=99, bonus=1050)
        new_div = row(date=20261102, totalCount=100, bonus=1200)
        desired, inserts, updates, result = self.select([dict(old_div, totalCount=100), new_div], [old_cap, old_div])
        self.assertEqual(inserts, [dict(new_div, totalCount=99)])
        self.assertEqual(updates, [])
        self.assertEqual(desired[('SH', '688316', 20261020)], old_div)
        self.assertIn('CAPITAL_VALUE', result['review_scopes'][0]['scopes'])

    def test_price_revision_blocks_whole_symbol_but_not_other_symbols(self):
        old = row(bonus=1000)
        _, inserts, updates, result = self.select([row(bonus=1050), row(date=20261102, bonus=1200), row('600000')], [old])
        self.assertEqual(inserts, [row('600000')])
        self.assertEqual(updates, [])
        self.assertEqual(result['price_held_symbols'], [['SH', '688316']])

    def test_missing_dividend_remains_price_hold(self):
        _, inserts, _, result = self.select([row(date=20261102, bonus=1200)], [row(bonus=1050)])
        self.assertEqual(inserts, [])
        self.assertEqual(result['price_held_symbols'], [['SH', '688316']])

    def test_legacy_price_evidence_not_forgotten_by_latest_capital_conflict(self):
        v = ledger.empty()
        original = classify(keyed([row(bonus=1200)], 'SH'), keyed([row(bonus=1050)], 'SH'))
        v = ledger.observe(v, original, {}, '/first', 't1')
        later = classify(keyed([row(date=20260930)], 'SH'), keyed([row()], 'SH'))
        v = ledger.observe(v, later, {}, '/second', 't2')
        self.assertIn('PRICE_ACTION', scopes.ledger_scopes(v, 'SH')[('SH', '688316')])
        self.assertTrue(ledger.quality_for(v, 'SH.688316')['adjustment_review_required'])

    def test_only_capital_history_does_not_mark_adjustment_error(self):
        v = ledger.observe(ledger.empty(), classify(keyed([row(date=20260930)], 'SH'), keyed([row()], 'SH')),
                           {}, '/first', 't1')
        quality = ledger.quality_for(v, 'SH.688316')
        self.assertTrue(quality['capital_review_required'])
        self.assertFalse(quality['adjustment_review_required'])
        self.assertFalse(quality['full_adjustment_acceptance'])

    def test_no_baseline_never_carries_future_capital_backwards(self):
        _, inserts, _, result = self.select([row(date=20260901, bonus=1050)], [row()],
                                            {('SH', '688316'): ['CAPITAL_DATE']})
        self.assertEqual(inserts, [])
        self.assertIn(['SH', '688316'], result['price_held_symbols'])

    def test_unknown_suogu_not_downgraded_by_capital_anomaly(self):
        _, inserts, _, result = self.select([row(date=20261102, suogu=.58, freeCount=101)], [row()])
        self.assertEqual(inserts, [])
        self.assertEqual(result['price_held_symbols'], [['SH', '688316']])

    def test_replay_keeps_hold_but_no_redundant_update(self):
        old, dividend = row(), row(date=20261102, bonus=1050)
        _, inserts, updates, _ = self.select([row(date=20260930), dict(dividend, totalCount=101)],
                                            [old, dividend], {('SH', '688316'): ['CAPITAL_DATE']})
        self.assertEqual(inserts, [])
        self.assertEqual(updates, [])


if __name__ == '__main__':
    unittest.main()
