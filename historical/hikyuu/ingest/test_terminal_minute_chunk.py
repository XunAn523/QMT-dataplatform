import json
import unittest
from historical.hikyuu.ingest.terminal_minute_chunk import convert_chunk


def row(stamp, epoch):
    return dict(source_index=stamp, time=str(epoch), open='12.17', high='12.44', low='12.03',
                close='12.14', volume='100', amount='121700')


class ChunkTests(unittest.TestCase):
    def test_sort_preserves_all_values_and_zero_volume(self):
        first = row('20240306093000', 1709688600000)
        last = row('20240306093100', 1709688660000)
        last.update(volume='0', amount='0')
        payload, summary = convert_chunk('600519.SH', '20240301', '20240306', [last, first])
        data = [json.loads(line) for line in payload.splitlines()]
        self.assertEqual(summary['rows'], 2)
        self.assertEqual(data[0]['date'], 1709688600)
        self.assertEqual(data[1]['volume'], 0)

    def test_empty_is_recorded_as_empty_not_a_suspension(self):
        payload, summary = convert_chunk('600519.SH', '20240301', '20240306', [])
        self.assertEqual(payload, b'')
        self.assertEqual(summary['rows'], 0)
        self.assertIsNone(summary['first_epoch'])
        with self.assertRaisesRegex(ValueError, 'security'):
            convert_chunk('BAD', '20240301', '20240306', [])

    def test_duplicate_or_outside_range_rejected(self):
        first = row('20240306093000', 1709688600000)
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            convert_chunk('600519.SH', '20240301', '20240306', [first, first])
        with self.assertRaisesRegex(ValueError, 'outside'):
            convert_chunk('600519.SH', '20240301', '20240305', [first])
        with self.assertRaisesRegex(ValueError, '31 calendar days'):
            convert_chunk('600519.SH', '20191231', '20200301', [])

    def test_input_time_mismatch_rejected(self):
        with self.assertRaisesRegex(ValueError, 'Index/time mismatch'):
            convert_chunk('600519.SH', '20240301', '20240306', [row('20240306093000', 1709688660000)])


if __name__ == '__main__':
    unittest.main()
