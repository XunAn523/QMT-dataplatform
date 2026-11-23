"""Archive audit keeps failures visible without losing earlier file evidence."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from audit_official_history_finance_archives import audit


class FinanceArchiveAuditTests(unittest.TestCase):
    def test_one_bad_archive_does_not_hide_other_results(self):
        entries = [dict(filename='a.zip', file_date=20240331),
                   dict(filename='b.zip', file_date=20240630)]

        def parse(entry):
            if entry['file_date'] == 20240630:
                raise ValueError('invalid ZIP header')
            return dict(status='OFFICIAL_HISTORY_PARSED_CANDIDATE_ONLY',
                        rows=2, valid_rows=2, by_market={'SH': 1, 'SZ': 1},
                        invalid_count=0)

        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            def save(path, value):
                path.write_text(json.dumps(value), encoding='utf-8')

            with patch('audit_official_history_finance_archives.parse_verified_archive', side_effect=parse), \
                    patch('audit_official_history_finance_archives.durable_json', side_effect=save), \
                    redirect_stdout(io.StringIO()):
                report = audit(entries, Path(folder))
            saved = json.loads((Path(folder) / 'progress.json').read_text(encoding='utf-8'))
            self.assertEqual(saved, report)
            self.assertEqual(report['status'], 'AUDIT_REVIEW_REQUIRED')
            self.assertEqual(report['completed_files'], 2)
            self.assertEqual(report['parsed_files'], 1)
            self.assertEqual(report['failed_files'], 1)
            self.assertEqual(report['by_market'], {'SH': 1, 'SZ': 1})
            self.assertTrue((Path(folder) / 'files' / '20240331.json').is_file())


if __name__ == '__main__':
    unittest.main()
