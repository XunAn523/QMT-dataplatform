from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
from historical.hikyuu.ingest.collect_terminal_minute_chunk import process


class ChunkCollectionTests(unittest.TestCase):
    def test_only_one_minute_no_fill_and_raw_preserved(self):
        api, frame = Mock(), Mock()
        frame.columns = ['time', 'open', 'high', 'low', 'close', 'volume', 'amount']
        frame.to_csv.return_value = ('source_index,time,open,high,low,close,volume,amount\n'
                                     '20240306093000,1709688600000,12.17,12.44,12.03,12.14,100,121700\n')
        api.get_local_data.return_value = {'600519.SH': frame}
        with tempfile.TemporaryDirectory() as folder:
            result = process(api, '600519.SH', '20240301', '20240306', Path(folder))
            self.assertEqual(result['candidate']['rows'], 1)
            self.assertEqual((Path(folder) / '1m-raw.csv').read_text(), frame.to_csv.return_value)
            self.assertFalse(result['database_written'])
            self.assertEqual(api.download_history_data.call_args.args[1], '1m')
            self.assertFalse(api.get_local_data.call_args.kwargs['fill_data'])
            self.assertEqual(api.get_local_data.call_args.kwargs['dividend_type'], 'none')

    def test_invalid_scope_never_downloads(self):
        api = Mock()
        with tempfile.TemporaryDirectory() as folder, self.assertRaises(ValueError):
            process(api, '600519.SH', '20191231', '20200301', Path(folder))
        api.download_history_data.assert_not_called()

    def test_missing_response_is_not_empty_or_suspension(self):
        api = Mock()
        api.get_local_data.return_value = {}
        with tempfile.TemporaryDirectory() as folder, self.assertRaisesRegex(ValueError, 'Missing source'):
            process(api, '600519.SH', '20240301', '20240306', Path(folder))


if __name__ == '__main__':
    unittest.main()
