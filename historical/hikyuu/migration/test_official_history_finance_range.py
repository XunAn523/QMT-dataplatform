"""Stop conditions for the sequential official financial-archive importer."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from import_official_history_finance_range import run, selected_reports


class OfficialFinanceRangeTests(unittest.TestCase):
    def setUp(self):
        self.reports = [({'file_date': 19881231, 'filename': 'old.zip'}, {}),
                        ({'file_date': 20240331, 'filename': 'first.zip'}, {})]
        # Keep this state-machine test portable across Windows and Linux.
        writer = patch('import_official_history_finance_range.durable_json',
                       side_effect=lambda path, data: Path(path).write_text(json.dumps(data)))
        writer.start()
        self.addCleanup(writer.stop)

    def test_first_verified_file_is_gated_and_excluded_from_writes(self):
        self.assertEqual([entry['file_date'] for entry, _ in selected_reports(self.reports, 19881231)],
                         [19881231])
        with tempfile.TemporaryDirectory() as directory:
            with patch('import_official_history_finance_range.process', side_effect=[
                {'status': 'ALREADY_PRESENT_SQL_VERIFIED', 'source_rows': 5291},
                {'status': 'EMPTY_OFFICIAL_ARCHIVE_NO_INSERT',
                 'insert_sent_this_run': False, 'source_rows': 0},
            ]) as importer:
                run(object(), self.reports, 19881231, Path(directory))
            self.assertEqual([call.kwargs['execute'] for call in importer.call_args_list],
                             [False, True])
            progress = json.loads((Path(directory) / 'progress.json').read_text())
            self.assertEqual(progress['status'], 'RANGE_FINISHED')
            self.assertEqual(progress['completed_files'], 1)
            self.assertEqual(progress['empty_files'], 1)

    def test_first_file_mismatch_stops_before_other_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch('import_official_history_finance_range.process', return_value={
                'status': 'READY_NOT_IMPORTED', 'source_rows': 5291,
            }) as importer:
                with self.assertRaisesRegex(ValueError, 'First historical-finance file'):
                    run(object(), self.reports, 19881231, Path(directory))
            self.assertEqual(importer.call_count, 1)
            progress = json.loads((Path(directory) / 'progress.json').read_text())
            self.assertEqual(progress['status'], 'RANGE_STOPPED')
            self.assertEqual(progress['completed_files'], 0)


if __name__ == '__main__':
    unittest.main()
