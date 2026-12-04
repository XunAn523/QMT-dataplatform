"""Regression for discarded child causes and deadline-hidden pytest failures."""
from concurrent.futures import Future
from io import BytesIO
import json
from threading import Event,Lock
from types import SimpleNamespace

import pytest
from realtime.async_storage.process import ProcessArchive
from realtime.async_storage.transport import write_control
from realtime.fit_archive.records import ArchiveError
from verification.native.async_storage.failure_evidence import Writer


def test_parent_retains_child_cause_and_locations():
    channel=BytesIO();frames=[dict(file='metadata.py',line=300,function='_transaction')]
    write_control(channel,dict(kind='failed',pid=17,epoch=1,deployment='test',
        error='Unavailable',frames=frames));channel.seek(0)
    archive=ProcessArchive.__new__(ProcessArchive)
    archive.child=SimpleNamespace(pid=17,stdout=channel)
    archive.epoch=1;archive.deployment='test';archive.lock=Lock();archive.ready=Event()
    future=Future();archive.pending={'request':dict(future=future)}
    archive.failed=None;archive.closed=False;archive.last={}
    archive._read()
    with pytest.raises(ArchiveError,match='Unavailable.*metadata.py.*_transaction'):future.result()
    assert archive.last['frames']==frames
    assert 'unconfirmed tail' not in archive.failed


def test_failure_written_before_suite_exit_and_credentials_redacted(tmp_path):
    path=tmp_path/'failures.jsonl';writer=Writer(path)
    writer.pytest_runtest_logreport(SimpleNamespace(failed=True,nodeid='case',when='call',duration=1.5,
        longreprtext='connect postgresql://tester:private@127.0.0.1/db password=hidden'))
    row=json.loads(path.read_text())
    assert row['nodeid']=='case' and row['duration_seconds']==1.5
    assert 'private' not in row['detail'] and 'hidden' not in row['detail']
    assert '<redacted>' in row['detail']
