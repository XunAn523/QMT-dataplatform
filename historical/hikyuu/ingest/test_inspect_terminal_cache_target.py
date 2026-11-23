import unittest
from unittest.mock import Mock, patch
from historical.hikyuu.ingest.inspect_terminal_cache_target import compare_cache
from historical.hikyuu.ingest.prepare_terminal_sample import convert


def raw(stamp, milliseconds):
    return dict(source_index=stamp, time=str(milliseconds), open='12.17', high='12.44',
                low='12.03', close='12.14', volume='100', amount='121700')


class CacheTargetTests(unittest.TestCase):
    def test_quarter_read_preserves_per_month_matches_and_errors(self):
        from datetime import datetime, timedelta, timezone
        source = []
        for month in (1, 2, 3):
            stamp = f'2024{month:02d}06093000'
            day = datetime(2024, month, 6, 9, 30, tzinfo=timezone(timedelta(hours=8)))
            source.append(raw(stamp, int(day.timestamp() * 1000)))
        encoded = [convert(row, '600519.SH', '1m', row['source_index'][:8])[0] for row in source]
        target = [encoded[0], dict(encoded[1], close=encoded[1]['close'] + 1)]
        snapshot = dict(table={'uuid': 'x'}, columns=[], rows=target)
        with patch('historical.hikyuu.ingest.inspect_terminal_cache_target.target_snapshot',
                   return_value=snapshot) as read:
            result = compare_cache(Mock(), '600519.SH', source)
        self.assertEqual(read.call_count, 2)
        self.assertEqual([m['identical_rows'] for m in result['months']], [1, 0, 0])
        self.assertEqual([m['conflicting_rows'] for m in result['months']], [0, 1, 0])
        self.assertEqual([m['missing_rows'] for m in result['months']], [0, 0, 1])

    def test_matching_cache_must_match_all_encoded_values(self):
        source = raw('20240306093000', 1709688600000)
        encoded, _ = convert(source, '600519.SH', '1m', '20240306')
        snapshot = dict(table={'uuid': 'x'}, columns=[], rows=[encoded])
        with patch('historical.hikyuu.ingest.inspect_terminal_cache_target.target_snapshot', return_value=snapshot):
            self.assertTrue(compare_cache(Mock(), '600519.SH', [source])['all_match'])
        snapshot['rows'] = [dict(encoded, close=encoded['close']+1)]
        with patch('historical.hikyuu.ingest.inspect_terminal_cache_target.target_snapshot', return_value=snapshot):
            result = compare_cache(Mock(), '600519.SH', [source])
        self.assertFalse(result['all_match'])
        self.assertEqual(len(result['conflicts']), 1)

    def test_missing_rows_are_not_called_confirmed(self):
        empty = dict(table={'uuid': 'x'}, columns=[], rows=[])
        with patch('historical.hikyuu.ingest.inspect_terminal_cache_target.target_snapshot', return_value=empty):
            result = compare_cache(Mock(), '600519.SH', [raw('20240306093000', 1709688600000)])
        self.assertFalse(result['all_match'])
        self.assertEqual(len(result['missing']), 1)

    def test_target_must_be_stable(self):
        one = dict(table={'uuid': 'x'}, columns=[], rows=[])
        two = dict(table={'uuid': 'changed'}, columns=[], rows=[])
        with patch('historical.hikyuu.ingest.inspect_terminal_cache_target.target_snapshot', side_effect=[one, two]):
            with self.assertRaisesRegex(ValueError, 'changed'):
                compare_cache(Mock(), '600519.SH', [raw('20240306093000', 1709688600000)])


if __name__ == '__main__':
    unittest.main()
