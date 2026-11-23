import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock


@unittest.skipUnless(os.name == 'nt', 'Windows byte-range lock integration')
class CoordinationTests(unittest.TestCase):
    def holder(self, root, symbol, delay):
        script = '''
import sys, time
from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock
with symbol_lock(sys.argv[1], sys.argv[2]):
    print("LOCKED", flush=True)
    time.sleep(float(sys.argv[3]))
'''
        process = subprocess.Popen([sys.executable, '-u', '-c', script, str(root), symbol, str(delay)],
                                   cwd=Path.cwd(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.assertEqual(process.stdout.readline().strip(), 'LOCKED')
        return process

    def test_same_symbol_waits_while_different_symbol_progresses(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            process = self.holder(root, '000333.SZ', 1.0)
            try:
                started = time.monotonic()
                with symbol_lock(root, '600519.SH'):
                    self.assertLess(time.monotonic()-started, 0.5)
                with symbol_lock(root, '000333.SZ', poll_seconds=0.03):
                    self.assertGreater(time.monotonic()-started, 0.5)
                self.assertEqual(process.wait(timeout=5), 0)
            finally:
                process.kill() if process.poll() is None else None
                process.communicate()

    def test_stop_interrupts_wait_without_taking_lock(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            process = self.holder(root, '000333.SZ', 1.5)
            stop = root/'STOP'
            timer = threading.Timer(0.2, stop.touch)
            timer.start()
            try:
                with self.assertRaisesRegex(RuntimeError, 'STOP'):
                    with symbol_lock(root, '000333.SZ', stop_file=stop, poll_seconds=0.03):
                        self.fail('must not enter')
            finally:
                timer.join()
                process.kill() if process.poll() is None else None
                process.communicate()

    def test_bad_symbol_never_creates_lock(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with self.assertRaises(ValueError):
                with symbol_lock(Path(tmp), '../escape'):
                    pass


if __name__ == '__main__':
    unittest.main()
