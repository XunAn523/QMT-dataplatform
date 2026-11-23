import unittest
from classify_weight_changes import classify, keyed
from audit_official_weight_source import FIELDS


def row(code='688316', date=20261015, **changes):
    r = dict(zip(FIELDS, ['SH', code, date, 0, 0, 0, 0, 0, 100, 80, 0]))
    return dict(r, **changes)


class ClassificationTests(unittest.TestCase):
    def run_case(self, source, target):
        return classify(keyed(source, 'SH'), keyed(target, 'SH'))

    def test_missing_event_holds_whole_symbol_not_other_symbols(self):
        result = self.run_case([row(date=20261030, bonus=100), row('600000')], [row()])
        self.assertEqual(result['held_symbols'], [['SH', '688316']])
        self.assertEqual(result['candidate_keys'], [['SH', '600000', 20261015]])
        self.assertFalse(result['publish_approved'])

    def test_unique_capital_move_is_candidate_but_still_held(self):
        result = self.run_case([row(date=20261030)], [row()])
        self.assertEqual(result['events'][0]['reason'], 'CAPITAL_DATE_MOVE_CANDIDATE')
        self.assertEqual(result['candidate_keys'], [])

    def test_multiple_identical_events_do_not_infer_date_move(self):
        for source, target in [([row(date=20261030), row(date=20261031)], [row()]),
                               ([row(date=20261030)], [row(), row(date=20261016)])]:
            result = self.run_case(source, target)
            self.assertEqual(result['events'][0]['reason'], 'SOURCE_RECORD_DISAPPEARED')

    def test_price_change_and_unknown_suogu_held(self):
        for changed in [row(bonus=100), row(suogu=.58), row(freeCount=101)]:
            self.assertEqual(self.run_case([changed], [row()])['candidate_keys'], [])

    def test_pure_capital_update_is_candidate(self):
        result = self.run_case([row(totalCount=110)], [row()])
        self.assertEqual(result['held_symbols'], [])
        self.assertEqual(result['events'][0]['reason'], 'CAPITAL_UPDATE_CANDIDATE')

    def test_unchanged_legacy_suogu_not_implicitly_repaired(self):
        result = self.run_case([row(suogu=.58)], [row(suogu=.58)])
        self.assertEqual(result['events'], [])

    def test_duplicate_and_nonfinite_rejected(self):
        for rows in [[row(), row()], [row(bonus=float('nan'))], [row(date=20260230)]]:
            with self.assertRaises(ValueError):
                keyed(rows, 'SH')

    def test_replay_after_candidate_applied_has_no_delta(self):
        result = self.run_case([row(), row('600000')], [row(), row('600000')])
        self.assertEqual(result['candidate_keys'], [])


if __name__ == '__main__':
    unittest.main()
