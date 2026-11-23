import unittest
from probe_hikyuu_detail_feasibility import fetch_day


class ProbeTests(unittest.TestCase):
    def test_short_page_does_not_stop_and_duplicates_preserved(self):
        responses = iter([[{'time': '09:30'}]*2, [{'time': '09:31'}], []])
        rows, info = fetch_day(lambda *a: next(responses), 'TRANSACTION', 1, '600030', 20261023)
        self.assertEqual(len(rows), 3)
        self.assertEqual(info['pages'], 2)
        self.assertFalse(info['cap_reached'])

    def test_cap_probe(self):
        calls = []
        def call(*args):
            calls.append(args)
            return [{'offset': args[3]}]
        rows, info = fetch_day(call, 'TRANSACTION', 1, '600030', 20261023)
        self.assertEqual(len(rows), 21)
        self.assertTrue(info['cap_reached'])
        self.assertEqual(calls[-1][3:5], (42000, 1))

    def test_repeated_page_rejected(self):
        with self.assertRaisesRegex(ValueError, 'Repeated'):
            fetch_day(lambda *a: [{'price': 1}], 'TRANSACTION', 1, '600030', 20261023)

    def test_partial_timeline_not_complete(self):
        _, info = fetch_day(lambda *a: [{}]*239, 'TIMELINE', 1, '600030', 20261023)
        self.assertEqual(info['status'], 'ROW_COUNT_REVIEW')

    def test_empty_not_error(self):
        rows, info = fetch_day(lambda *a: [], 'TRANSACTION', 1, '600030', 20261023)
        self.assertEqual(rows, [])
        self.assertEqual(info['status'], 'EMPTY')


if __name__ == '__main__':
    unittest.main()
