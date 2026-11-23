"""Fail-closed decisions for resuming an interrupted Windows daily producer."""
from datetime import date
import json
import os
from pathlib import Path
import re
import uuid
from contextlib import AbstractContextManager


SCHEMA = 'windows-daily-recovery-v1'
PHASES = ('PREPARING', 'CAPTURING', 'RECOVERY')
STATES = ('RUNNING', 'VERIFIED', 'BLOCKED')
FIELDS = {'schema', 'trade_day', 'revision', 'run_id', 'state', 'phase', 'plan_sha256', 'has_review'}


class RecoveryEvidencePending(Exception):
    """Allow the receiver time to finish ACKs before declaring manual review."""


class UnexpectedChildExit(Exception):
    """A capture child crashed before it could publish its phase outcome."""


def is_capture_process_crash(code):
    # Windows NTSTATUS: access violation, stack buffer overrun, out of memory.
    return isinstance(code, int) and (code & 0xffffffff) in (0xc0000005, 0xc0000409, 0xc0000017)


def validate(value):
    if not isinstance(value, dict) or set(value) != FIELDS or value['schema'] != SCHEMA:
        raise ValueError('Invalid Windows recovery journal')
    day = value['trade_day']
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError('Invalid Windows recovery day')
    if not isinstance(value['revision'], str) or not re.fullmatch(r'[0-9a-f]{40}', value['revision']):
        raise ValueError('Invalid Windows recovery revision')
    if not isinstance(value['run_id'], str) or not re.fullmatch(r'[0-9a-f]{32}', value['run_id']):
        raise ValueError('Invalid Windows recovery identity')
    if value['state'] not in STATES or value['phase'] not in PHASES:
        raise ValueError('Invalid Windows recovery state')
    if type(value['has_review']) is not bool:
        raise ValueError('Invalid Windows recovery review flag')
    plan = value['plan_sha256']
    if value['phase'] == 'PREPARING':
        if plan is not None:
            raise ValueError('Unexpected early plan')
    elif not isinstance(plan, str) or not re.fullmatch(r'[0-9a-f]{64}', plan):
        raise ValueError('Invalid Windows recovery plan')
    return value


def read(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 4096:
        raise ValueError('Invalid Windows recovery journal path')
    return validate(json.loads(path.read_bytes()))


def save(path, value):
    validate(value)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError('Invalid Windows recovery journal path')
    tmp = path.with_name('.recovery-' + uuid.uuid4().hex + '.tmp')
    try:
        with tmp.open('x', encoding='utf-8') as f:
            json.dump(value, f, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def permits_snapshot(entries):
    """Review or uncertain writes must never authorize unattended recovery."""
    if not isinstance(entries, dict):
        return False
    return all(isinstance(v, dict) and v.get('status') == 'SYMBOL_VERIFIED'
               and type(v.get('production_writes')) is bool
               for v in entries.values())


def sources_have_verified_receipts(repo, journal, entries):
    """Never automatically replay an existing source without its verified ACK."""
    from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state
    plan, day = journal['plan_sha256'], journal['trade_day']
    control = Path(repo) / 'artifacts/historical/hikyuu/terminal_daily_runs' / plan
    if control.is_symlink() or (control / 'STOP').exists() or (control / 'STOP').is_symlink():
        raise ValueError('Windows daily STOP or invalid control path')
    sources = control / 'sources' / day
    if (control / 'sources').is_symlink() or sources.is_symlink():
        raise ValueError('Invalid daily sources directory')
    if not sources.exists():
        return True
    if not sources.is_dir():
        raise ValueError('Invalid daily sources directory')
    directories = list(sources.iterdir())
    if len(directories) > 20000:
        raise ValueError('Daily source inventory exceeds limit')
    for directory in directories:
        if directory.is_symlink() or not directory.is_dir() or not re.fullmatch(r'[0-9]{6}_(SH|SZ|BJ)', directory.name):
            raise ValueError('Invalid daily source entry')
        path = directory / 'state.json'
        if path.is_symlink():
            raise ValueError('Invalid daily source state')
        if not path.exists():
            continue  # No bundle can be delivered before its state is durable.
        if not path.is_file() or path.stat().st_size > 65536:
            raise ValueError('Invalid daily source state')
        state = load_state(path)
        code = directory.name.replace('_', '.')
        digest = state.get('bundle_sha256') if isinstance(state, dict) else None
        if (not isinstance(state, dict) or state.get('schema') != 'terminal-daily-delivery-state-v1'
                or state.get('code') != code or state.get('trade_day') != day
                or state.get('status') not in ('STAGED', 'DELIVERED_NOT_PUBLISHED')
                or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)):
            raise ValueError('Daily source state requires review')
        receipt = entries.get(digest)
        if receipt is None:
            return False
        if receipt.get('code') != code or receipt.get('status') != 'SYMBOL_VERIFIED':
            raise ValueError('Daily source receipt requires review')
    return True


def phase_is_idle(repo, journal):
    """Do not resume while an orphaned per-plan capture process holds its lock."""
    if journal['phase'] == 'PREPARING':
        return True
    import msvcrt
    control = Path(repo) / 'artifacts/historical/hikyuu/terminal_daily_runs' / journal['plan_sha256']
    lock = control / 'runner.lock'
    if control.is_symlink() or lock.is_symlink():
        raise ValueError('Invalid Windows daily phase lock')
    if not lock.exists():
        return True
    with lock.open('r+b') as stream:
        try:
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
    return True


def check_resume_evidence(repo, journal, parent, sftp):
    """Read and validate server evidence before reusing an interrupted plan."""
    import posixpath
    from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotReader
    from historical.hikyuu.ingest.daily_integrated_recovery import NAME, decode
    from historical.hikyuu.ingest.daily_market_run_plan import load_plan
    from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote
    if journal['phase'] == 'PREPARING':
        return
    day, plan = journal['trade_day'], journal['plan_sha256']
    ref = json.loads(read_remote(sftp, posixpath.join(parent, 'hikyuu_market_daily_plans',
                                                     'reference_' + day + '.json'), 4096))
    if (ref.get('trade_day'), ref.get('plan_sha256')) != (day, plan):
        raise ValueError('Recovery reference differs')
    raw = read_remote(sftp, posixpath.join(parent, 'hikyuu_market_daily_plans',
                                           'plan_' + plan + '.json'), 4*1024*1024)
    if load_plan(raw, plan).get('trade_day') != day:
        raise ValueError('Recovery plan differs')
    run = posixpath.join(parent, 'hikyuu_terminal_daily', 'run_' + plan)
    reader = SnapshotReader(sftp, posixpath.join(run, 'hikyuu_terminal_daily_results'), plan, day)
    reader.refresh(force=True)
    if not permits_snapshot(reader.entries):
        raise ValueError('Recovery ACK requires review')
    if not sources_have_verified_receipts(repo, journal, reader.entries):
        raise RecoveryEvidencePending('Recovery source is missing a verified ACK')
    if journal['phase'] == 'RECOVERY':
        try:
            raw = read_remote(sftp, posixpath.join(run, 'automatic', NAME), 4096)
        except FileNotFoundError:
            return
        outcome = decode(raw, day, plan, journal['run_id'])
        if outcome['state'] == 'VERIFIED':
            raise AlreadyVerified()
        if outcome['state'] == 'INCOMPLETE':
            raise ValueError('Previous integrated recovery requires review')


class AlreadyVerified(Exception):
    """A prior producer has a verified server completion."""


class RecoverySession(AbstractContextManager):
    """Hold the whole-run Windows lock and persist unexpected interruption state."""
    def __init__(self, root, day, revision, resume_check):
        self.root, self.day, self.revision = Path(root), day, revision
        self.resume_check = resume_check
        self.state = None
        self.lock = None

    def __enter__(self):
        import msvcrt
        self.root.mkdir(parents=True, exist_ok=True)
        if self.root.is_symlink():
            raise ValueError('Invalid Windows recovery directory')
        if (self.root / 'STOP').exists() or (self.root / 'STOP').is_symlink():
            raise ValueError('Windows daily recovery STOP is set')
        path = self.root / 'producer.lock'
        if path.is_symlink():
            raise ValueError('Invalid Windows recovery lock')
        self.lock = path.open('a+b')
        try:
            self.lock.seek(0, os.SEEK_END)
            if self.lock.tell() == 0:
                self.lock.write(b'0')
                self.lock.flush()
            self.lock.seek(0)
            msvcrt.locking(self.lock.fileno(), msvcrt.LK_NBLCK, 1)
            prior_path = self.root / (self.day + '.json')
            previous = read(prior_path) if prior_path.exists() or prior_path.is_symlink() else None
            if previous:
                if previous['trade_day'] != self.day or previous['revision'] != self.revision:
                    raise ValueError('Previous Windows recovery identity differs')
                if previous['state'] == 'VERIFIED':
                    raise AlreadyVerified()
                if previous['state'] != 'RUNNING' or previous['has_review']:
                    raise ValueError('Previous Windows run requires review')
                try:
                    self.resume_check(previous)
                except AlreadyVerified:
                    previous['state'] = 'VERIFIED'
                    save(prior_path, previous)
                    raise
                except Exception:
                    previous['state'] = 'BLOCKED'
                    save(prior_path, previous)
                    raise
            self.state = dict(schema=SCHEMA, trade_day=self.day, revision=self.revision,
                              run_id=previous['run_id'] if previous else uuid.uuid4().hex, state='RUNNING',
                              phase=previous['phase'] if previous else 'PREPARING',
                              plan_sha256=previous['plan_sha256'] if previous else None,
                              has_review=False)
            save(prior_path, self.state)
            return self
        except BaseException:
            self.lock.close()
            self.lock = None
            raise

    def bind_plan(self, plan):
        if self.state['plan_sha256'] not in (None, plan):
            raise ValueError('Previous Windows recovery plan differs')
        self.state.update(phase='CAPTURING', plan_sha256=plan)
        save(self.root / (self.day + '.json'), self.state)

    def review(self):
        if not self.state['has_review']:
            self.state['has_review'] = True
            save(self.root / (self.day + '.json'), self.state)

    def wait_for_recovery(self):
        self.state['phase'] = 'RECOVERY'
        save(self.root / (self.day + '.json'), self.state)

    def verified(self):
        self.state['state'] = 'VERIFIED'
        save(self.root / (self.day + '.json'), self.state)

    def __exit__(self, exc_type, exc, traceback):
        import msvcrt
        try:
            safe_crash = exc_type is not None and issubclass(exc_type, UnexpectedChildExit) and not self.state['has_review']
            if self.state and self.state['state'] != 'VERIFIED' and not safe_crash:
                self.state['state'] = 'BLOCKED'
                save(self.root / (self.day + '.json'), self.state)
        finally:
            self.lock.seek(0)
            msvcrt.locking(self.lock.fileno(), msvcrt.LK_UNLCK, 1)
            self.lock.close()
        return False
