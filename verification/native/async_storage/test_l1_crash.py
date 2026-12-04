"""Real process crashes; native files and PostgreSQL survive independently."""
import asyncio
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import pytest
from verification.native.async_storage.test_l1_storage import opened,SessionState,Owner,keys

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated PostgreSQL required')


@pytest.mark.parametrize('point',['before_commit','after_commit','before_send','after_send'])
def test_crash_boundary_never_regrants_committed_send(tmp_path,point):
    dep='as4_crash_'+uuid4().hex;root=tmp_path/'data'
    child=subprocess.run([sys.executable,str(Path(__file__).with_name('l1_crash.py')),str(root),dep,point],
        capture_output=True,text=True,timeout=40)
    assert child.returncode==73,child.stderr
    assert child.stdout.strip()==('SEND_ATTEMPT' if point=='after_send' else '')
    async def run():
        async with opened(root,dep) as (store,c):
            def recover():
                state=SessionState(store,c,Owner(root),'2026-12-03')
                assert state.get('source_cut')==dict(sequence=123,decimal='0.100000000000000000001')
                assert state.reserve_many(keys())==(point=='before_commit',)*5
                assert state.reserve_many(keys())==(False,)*5
                state.close()
            await c.run(recover)
    asyncio.run(run())
