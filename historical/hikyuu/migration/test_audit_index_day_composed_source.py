"""Daily index composed-source precedence and target comparison tests."""
import unittest

from audit_index_day_composed_source import TARGET_FIELDS, compare, compose


def values(seed):
    return dict(zip(TARGET_FIELDS, range(seed, seed + len(TARGET_FIELDS))))


class ComposedDailySourceTests(unittest.TestCase):
    def test_tdx_wins_overlap(self):
        archive = {('SH', '000001', 1): values(10),
                   ('SH', '000001', 2): values(20)}
        tdx = {('SH', '000001', 2): values(200),
               ('SH', '000001', 3): values(30)}
        candidate, overlap, fallback = compose(
            archive, tdx, {('SH', '000001'): 'BARS'})
        self.assertNotIn(('SH', '000001', 1), candidate)
        self.assertEqual(candidate[('SH', '000001', 2)], values(200))
        self.assertEqual(candidate[('SH', '000001', 3)], values(30))
        self.assertEqual(overlap['different'], 1)
        self.assertEqual(overlap['archive_key_missing_from_tdx'], 1)
        self.assertEqual(fallback, {})

    def test_archive_fills_entire_empty_tdx_identity(self):
        candidate, overlap, fallback = compose(
            {('SZ', '980015', 1): values(1)}, {},
            {('SZ', '980015'): 'SOURCE_EMPTY'})
        self.assertEqual(len(candidate), 1)
        self.assertEqual(overlap, {})
        self.assertEqual(fallback, {'SZ': 1})

    def test_tdx_supplies_identity_without_archive(self):
        candidate, overlap, fallback = compose(
            {}, {('SZ', '399001', 1): values(1)},
            {('SZ', '399001'): 'BARS'})
        self.assertEqual(len(candidate), 1)
        self.assertEqual(overlap, {})
        self.assertEqual(fallback, {})

    def test_target_comparison_is_exact_by_full_row(self):
        candidate = {('BJ', '899050', 1): values(1),
                     ('SH', '000001', 1): values(10),
                     ('SZ', '399001', 1): values(20)}
        target = {('BJ', '899050', 1): values(1),
                  ('SH', '000001', 1): values(11),
                  ('SZ', '399002', 1): values(20)}
        report, per_identity = compare(candidate, target)
        self.assertEqual(report['counts'], dict(exact=1, missing=1,
                                                conflicting=1, unexpected=1))
        self.assertEqual(report['examples']['conflicting'][0]['different_fields'],
                         list(TARGET_FIELDS))
        self.assertEqual(len(per_identity), 4)


if __name__ == '__main__':
    unittest.main()
