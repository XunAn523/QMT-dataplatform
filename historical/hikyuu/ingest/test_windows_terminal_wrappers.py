from pathlib import Path
import unittest


class WindowsWrapperTests(unittest.TestCase):
    def test_terminal_paths_are_parameters_and_scripts_are_ascii(self):
        root = Path(__file__).resolve().parents[3]
        directory = root / 'deploy/historical/hikyuu/windows'
        for name in ('inspect_minute_cache_coverage.ps1', 'run_holdings_minute_backfill.ps1', 'run_cache_cleanup_trial.ps1'):
            data = (directory / name).read_bytes()
            text = data.decode('ascii')
            self.assertIn('[string]$Terminal', text)
            self.assertIn('--terminal (Resolve-Path -LiteralPath $Terminal).Path', text)


if __name__ == '__main__':
    unittest.main()
