import os
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import queue
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.history_worker_attestation import (
    EXPECTED, create_proof, history_guard, process_start_token, require_active_cooperative, source_hashes, validate_proof,
)
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state


class HistoryAttestationTests(unittest.TestCase):
    def test_proof_requires_matching_worker_source_and_live_process_identity(self):
        source=Path(__file__).resolve().parent
        self.assertEqual(source_hashes(source),EXPECTED)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with patch('historical.hikyuu.ingest.history_worker_attestation.process_start_token',return_value=12345):
                proof=create_proof(tmp,'a'*64,source)
            self.assertEqual(load_state(Path(tmp)/'cooperative-history.json'),proof)
            self.assertTrue(validate_proof(proof,'a'*64,source,identity=lambda pid:12345))
            self.assertFalse(validate_proof(proof,'a'*64,source,identity=lambda pid:67890))
            self.assertFalse(validate_proof(proof,'b'*64,source,identity=lambda pid:12345))
            copied=Path(tmp)/'copy'
            copied.mkdir()
            for name in EXPECTED: shutil.copyfile(source/name,copied/name)
            (copied/'parallel_terminal_backfill.py').write_text('changed')
            self.assertFalse(validate_proof(proof,'a'*64,copied,identity=lambda pid:12345))

    @unittest.skipUnless(os.name=='nt','Windows process creation identity')
    def test_current_process_has_stable_creation_identity(self):
        first=process_start_token(os.getpid())
        self.assertIsInstance(first,int)
        self.assertEqual(process_start_token(os.getpid()),first)

    @unittest.skipUnless(os.name=='nt','Windows byte-range lock')
    def test_completed_history_lock_remains_held_during_daily_capture(self):
        import msvcrt
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            (root/'runner.lock').write_bytes(b'0')
            (root/'summary.json').write_text(json.dumps(dict(status='MARKET_BACKFILL_CAPTURE_FINISHED_COVERAGE_NOT_VERIFIED',
                counts=dict(ACK_VERIFIED=8247*9,EMPTY_UNRESOLVED=0,REVIEW_REQUIRED=0,PRE_LISTING_EXCLUDED=0))))
            with history_guard(root,'a'*64,Path(__file__).parent) as mode:
                self.assertEqual(mode,'FINISHED_LOCKED')
                with (root/'runner.lock').open('r+b') as second:
                    with self.assertRaises(OSError): msvcrt.locking(second.fileno(),msvcrt.LK_NBLCK,1)
            with (root/'runner.lock').open('r+b') as second:
                msvcrt.locking(second.fileno(),msvcrt.LK_NBLCK,1)
                second.seek(0)
                msvcrt.locking(second.fileno(),msvcrt.LK_UNLCK,1)

    @unittest.skipUnless(os.name=='nt','Windows independent process locking')
    def test_running_attested_history_is_detected_across_processes(self):
        source=Path(__file__).resolve().parent
        code='''
import msvcrt,sys
from pathlib import Path
from historical.hikyuu.ingest.history_worker_attestation import create_proof
root=Path(sys.argv[1])
with (root/'runner.lock').open('r+b') as lock:
    msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
    create_proof(root,'a'*64,Path(sys.argv[2]))
    print('READY',flush=True)
    sys.stdin.readline()
    lock.seek(0)
    msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
'''
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            (root/'runner.lock').write_bytes(b'0')
            child=subprocess.Popen([sys.executable,'-u','-c',code,str(root),str(source)],
                                   stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            try:
                lines=queue.Queue()
                threading.Thread(target=lambda:lines.put(child.stdout.readline()),daemon=True).start()
                self.assertEqual(lines.get(timeout=15).strip(),'READY')
                self.assertTrue(require_active_cooperative(root,'a'*64,source))
                child.stdin.write('\n')
                child.stdin.flush()
                self.assertEqual(child.wait(timeout=15),0)
                with self.assertRaisesRegex(ValueError,'completion'):
                    require_active_cooperative(root,'a'*64,source)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=15)
                for pipe in (child.stdin,child.stdout,child.stderr):
                    if pipe:pipe.close()

    @unittest.skipUnless(os.name=='nt','Windows independent process locking')
    def test_active_history_without_attestation_blocks_daily_capture(self):
        source=Path(__file__).resolve().parent
        code="import msvcrt,sys; f=open(sys.argv[1],'r+b'); msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1); print('READY',flush=True); sys.stdin.readline()"
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            (root/'runner.lock').write_bytes(b'0')
            child=subprocess.Popen([sys.executable,'-u','-c',code,str(root/'runner.lock')],
                                   stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            try:
                lines=queue.Queue()
                threading.Thread(target=lambda:lines.put(child.stdout.readline()),daemon=True).start()
                self.assertEqual(lines.get(timeout=15).strip(),'READY')
                with self.assertRaisesRegex(ValueError,'no compatibility proof'):
                    require_active_cooperative(root,'a'*64,source)
            finally:
                if child.poll() is None:
                    child.stdin.write('\n')
                    child.stdin.flush()
                    child.wait(timeout=15)
                for pipe in (child.stdin,child.stdout,child.stderr):
                    if pipe:pipe.close()


if __name__ == '__main__':
    unittest.main()
