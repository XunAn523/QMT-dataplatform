"""Identify a running Windows history worker that waits for symbol locks."""
import hashlib
import json
import os
from pathlib import Path
import re
from contextlib import contextmanager

from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save_state

EXPECTED = {
    'parallel_terminal_backfill.py':'f6371d8d90db450056ecc61bf93f93b0114bed986d9f5e052c204620f1bbca1f',
    'terminal_symbol_coordination.py':'0105878e2a3249b0014afd1d1b68f322a5e28344b34d30490a7838f6a4a0827c',
}


def source_hashes(directory):
    directory=Path(directory)
    return {name:hashlib.sha256((directory/name).read_bytes().replace(b'\r\n',b'\n')).hexdigest()
            for name in EXPECTED}


def process_start_token(pid):
    if os.name != 'nt' or type(pid) is not int or pid <= 0:
        raise ValueError('Expected Windows process identity')
    import ctypes
    from ctypes import wintypes
    kernel=ctypes.WinDLL('kernel32',use_last_error=True)
    kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
    kernel.OpenProcess.restype=wintypes.HANDLE
    kernel.GetProcessTimes.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.FILETIME),ctypes.POINTER(wintypes.FILETIME),
                                     ctypes.POINTER(wintypes.FILETIME),ctypes.POINTER(wintypes.FILETIME)]
    kernel.GetProcessTimes.restype=wintypes.BOOL
    kernel.GetExitCodeProcess.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.DWORD)]
    kernel.GetExitCodeProcess.restype=wintypes.BOOL
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    kernel.CloseHandle.restype=wintypes.BOOL
    handle=kernel.OpenProcess(0x1000,False,pid)
    if not handle: return None
    try:
        created,exited,kernel_time,user_time=(wintypes.FILETIME() for _ in range(4))
        if not kernel.GetProcessTimes(handle,ctypes.byref(created),ctypes.byref(exited),
                                      ctypes.byref(kernel_time),ctypes.byref(user_time)):
            return None
        exit_code=wintypes.DWORD()
        if not kernel.GetExitCodeProcess(handle,ctypes.byref(exit_code)) or exit_code.value != 259: return None
        return (created.dwHighDateTime<<32)|created.dwLowDateTime
    finally:
        kernel.CloseHandle(handle)


def create_proof(root,plan_sha256,source_dir):
    if not re.fullmatch(r'[0-9a-f]{64}',plan_sha256): raise ValueError('Invalid historical plan')
    hashes=source_hashes(source_dir)
    if hashes != EXPECTED: raise ValueError('History worker source does not match cooperative version')
    pid=os.getpid()
    started=process_start_token(pid)
    if started is None: raise ValueError('History worker identity unavailable')
    proof=dict(schema='terminal-history-cooperative-lock-v1',plan_sha256=plan_sha256,
               pid=pid,process_start=started,source_hashes=hashes)
    save_state(Path(root)/'cooperative-history.json',proof)
    return proof


def validate_proof(proof,plan_sha256,source_dir,identity=process_start_token):
    if (not isinstance(proof,dict) or proof.get('schema')!='terminal-history-cooperative-lock-v1'
            or proof.get('plan_sha256')!=plan_sha256 or proof.get('source_hashes')!=EXPECTED
            or source_hashes(source_dir)!=EXPECTED or type(proof.get('pid')) is not int
            or type(proof.get('process_start')) is not int):
        return False
    try: return identity(proof['pid']) == proof['process_start']
    except (OSError,ValueError): return False


def _finished(root):
    summary_path=root/'summary.json'
    if summary_path.is_symlink() or not summary_path.is_file() or summary_path.stat().st_size>65536:
        raise ValueError('No active history runner or verified completion')
    summary=json.loads(summary_path.read_text(encoding='utf-8'))
    counts=summary.get('counts',{})
    expected={'ACK_VERIFIED','EMPTY_UNRESOLVED','REVIEW_REQUIRED','PRE_LISTING_EXCLUDED'}
    if (summary.get('status')!='MARKET_BACKFILL_CAPTURE_FINISHED_COVERAGE_NOT_VERIFIED'
            or not isinstance(counts,dict) or set(counts)!=expected
            or any(type(value) is not int or value<0 for value in counts.values())
            or sum(counts.values()) != 8247*9):
        raise ValueError('Historical completion record requires review')


@contextmanager
def history_guard(root,plan_sha256,source_dir):
    """Allow an attested runner, or hold its lock after clean completion."""
    if os.name != 'nt': raise ValueError('Windows only')
    import errno
    import msvcrt
    root=Path(root)
    if (root/'STOP').exists(): raise ValueError('Historical STOP is set')
    lock_path=root/'runner.lock'
    if lock_path.is_symlink() or not lock_path.is_file(): raise ValueError('History runner lock unavailable')
    with lock_path.open('r+b') as lock:
        lock.seek(0)
        acquired=False
        try: msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        except OSError as exc:
            if exc.errno not in (errno.EACCES,errno.EAGAIN,errno.EDEADLK) and getattr(exc,'winerror',None) not in (33,36):
                raise
        else:
            acquired=True
        if acquired:
            try:
                _finished(root)
                if (root/'STOP').exists(): raise ValueError('Historical STOP is set')
                yield 'FINISHED_LOCKED'
            finally:
                lock.seek(0)
                msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
        else:
            path=root/'cooperative-history.json'
            if path.is_symlink() or not path.is_file(): raise ValueError('History worker has no compatibility proof')
            if not validate_proof(load_state(path),plan_sha256,source_dir):
                raise ValueError('History worker compatibility proof is stale or invalid')
            yield 'ACTIVE_COOPERATIVE'


def require_active_cooperative(root,plan_sha256,source_dir):
    with history_guard(root,plan_sha256,source_dir) as mode:
        if mode != 'ACTIVE_COOPERATIVE': raise ValueError('History runner completed; restart daily capture safely')
    return True
