import unittest
from contextlib import redirect_stdout
import io
from unittest.mock import call, patch

from historical.hikyuu.ingest import run_daily_automatic_capture as module


class ProducerHandoffTests(unittest.TestCase):
    def test_parent_is_created_before_automatic_directory(self):
        with patch.object(module, 'ensure_dir') as ensure:
            directory = module.ensure_producer_directories('sftp', '/delivery', 'a' * 64)
        root = '/delivery/hikyuu_terminal_daily/run_' + 'a' * 64
        self.assertEqual(directory, root + '/automatic')
        self.assertEqual(ensure.call_args_list, [call('sftp', root), call('sftp', root + '/automatic')])

    def test_invalid_plan_never_touches_sftp(self):
        with patch.object(module, 'ensure_dir') as ensure:
            with self.assertRaisesRegex(ValueError, 'plan identity'):
                module.ensure_producer_directories('sftp', '/delivery', '../bad')
        ensure.assert_not_called()

    def test_failure_reports_only_exception_type_before_reraising(self):
        output = io.StringIO()
        with patch.object(module, 'main', side_effect=PermissionError('private diagnostic detail')), redirect_stdout(output):
            with self.assertRaises(PermissionError):
                module.run_with_error_report()
        self.assertIn('AUTOMATIC_CAPTURE_ERROR', output.getvalue())
        self.assertIn('PermissionError', output.getvalue())
        self.assertNotIn('private diagnostic detail', output.getvalue())


if __name__ == '__main__':
    unittest.main()
