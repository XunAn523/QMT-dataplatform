"""Official fund-name mutation gates."""
import unittest
from unittest.mock import patch

import reconcile_official_fund_names as names


class FundNameTests(unittest.TestCase):
    def test_plan_only_allows_existing_valid_fund_name_change(self):
        source = [dict(source='fund', market='SH', code='508000', name='全称')]
        target = [dict(market='SH', code='508000', name='简称', type=5,
                       valid=1, startDate=20261015, endDate=99999999)]
        with (patch.object(names, 'EXPECTED_STOCK_ROWS', 1),
              patch.object(names, 'EXPECTED_SOURCE_ROWS', 1),
              patch.object(names, 'EXPECTED_FUND_ROWS', 1),
              patch.object(names, 'EXPECTED_NAME_CHANGES', 1)):
            self.assertEqual(names.plan(source, target)[0]['new_name'], '全称')
            target[0]['valid'] = 0
            with self.assertRaisesRegex(ValueError, 'validity'):
                names.plan(source, target)

    def test_mutation_encodes_utf8_name_as_hex(self):
        sql = names.mutation_sql([dict(code='508000', new_name="甲'基金")])
        self.assertIn("unhex('e794b227e59fbae98791')", sql)
        self.assertIn("WHERE market='SH' AND code IN ('508000')", sql)
        self.assertIn('mutations_sync=2', sql)


if __name__ == '__main__':
    unittest.main()
