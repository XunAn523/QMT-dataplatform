import unittest
from historical.hikyuu.ingest.preflight_terminal_minute import reconcile, normalize_target


def row(date=1, close=10):
    return dict(market='SH', code='600519', date=date, open=10, high=11, low=9,
                close=close, amount=100, volume=1000)


class MinuteReconcileTests(unittest.TestCase):
    def test_quoted_clickhouse_uint64_is_compared_numerically(self):
        target = row()
        target['amount'], target['volume'] = '100', '1000'
        result = reconcile([row()], normalize_target([target]))
        self.assertEqual(result['identical_rows'], 1)
        with self.assertRaises(ValueError):
            normalize_target([dict(target, amount='1.5')])

    def test_missing_identical_conflicting_and_extra_are_distinct(self):
        result = reconcile([row(1), row(2), row(3)], [row(1), row(2, close=9), row(4)])
        self.assertEqual(result['identical_rows'], 1)
        self.assertEqual(result['missing'], [row(3)])
        self.assertEqual(len(result['conflicts']), 1)
        self.assertEqual(result['target_only_rows'], 1)

    def test_duplicate_source_or_target_never_silently_deduplicates(self):
        for source, target in [([row(), row()], []), ([row()], [row(), row()])]:
            with self.assertRaisesRegex(ValueError, 'Duplicate'):
                reconcile(source, target)

    def test_changed_schema_never_passes(self):
        with self.assertRaisesRegex(ValueError, 'fields'):
            reconcile([dict(row(), extra=1)], [])


if __name__ == '__main__':
    unittest.main()
