"""Read-only weight-audit gates and exact comparison."""
import unittest

from audit_official_weight_source import ReadOnlySink, compare, normalize_source


def weight(value):
    return ['BJ', '920000', 20261015, value, 0, 0, 0, 0, 100, 80, 0]


class WeightSourceAuditTests(unittest.TestCase):
    def test_exact_value_comparison(self):
        source = normalize_source([weight(1.5)], 'BJ')
        target = {('BJ', '920000', 20261015): dict(zip(
            ('market','code','date','countAsGift','countForSell','priceForSell',
             'bonus','countOfIncreasement','totalCount','freeCount','suogu'), weight(1.5)))}
        self.assertEqual(compare(source, target)['changed_value_rows'], 0)
        target[('BJ', '920000', 20261015)]['countAsGift'] = 1.6
        self.assertEqual(compare(source, target)['changed_value_rows'], 1)

    def test_duplicate_source_key_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            normalize_source([weight(1.5), weight(1.5)], 'BJ')

    def test_sink_refuses_database_commands(self):
        with self.assertRaisesRegex(ValueError, 'database command'):
            ReadOnlySink(None).command('delete from hku_base.stkweight')


if __name__ == '__main__':
    unittest.main()
