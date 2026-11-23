import unittest
from types import SimpleNamespace
from probe_hikyuu_detail_client_memory import probe, verify_rows


class MemoryChecks(unittest.TestCase):
    def test_sdk_boundary_requires_typed_container(self):
        import numpy as np
        import pandas as pd

        class TransList(list):
            pass

        calls = []

        def to_numpy(records):
            if type(records) is not TransList:
                raise TypeError('Expected SDK TransList, not Python list')
            calls.append(records)
            return np.array(records, dtype=[('datetime', 'datetime64[ns]'),
                                           ('price', 'f8'), ('vol', 'f8'), ('direct', 'i4')])

        sdk = SimpleNamespace(TransList=TransList, Datetime=lambda _: '2026-10-23T10:00:00',
                              TransRecord=lambda *args: args, translist_to_np=to_numpy,
                              translist_to_df=lambda rows: pd.DataFrame(to_numpy(rows)))
        result = probe(sdk)
        self.assertEqual(set(result), {'numpy', 'dataframe', 'repeat_numpy'})
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(rows is calls[0] for rows in calls))
        with self.assertRaises(TypeError):
            to_numpy(list(calls[0]))

    def rows(self):
        return [dict(datetime='2026-10-23 10:00:00', price=11.44, vol=i+1, direct=8)
                for i in range(21)]

    def test_equal_times_and_unknown_direction_are_preserved(self):
        self.assertEqual(verify_rows(self.rows())['rows'], 21)

    def test_dropped_or_reordered_records_rejected(self):
        for rows in (self.rows()[:-1], list(reversed(self.rows()))):
            with self.assertRaises(ValueError):
                verify_rows(rows)

    def test_price_time_or_direction_changes_rejected(self):
        for field, value in [('price', 1.144), ('datetime', '2026-10-23 10:00:03'),
                             ('direct', 2)]:
            rows = self.rows()
            rows[0][field] = value
            with self.assertRaises(ValueError):
                verify_rows(rows)


if __name__ == '__main__':
    unittest.main()
