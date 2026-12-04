"""Legacy operational launchers must reject before touching user state."""
import ast
import importlib
from pathlib import Path
import subprocess
import sys
import os
import pytest

from realtime.async_storage.legacy_boundary import RetiredStorage

ROOT=Path(__file__).resolve().parents[3]


def test_production_sources_have_no_sqlite_import():
    found=[]
    for directory in ('realtime','shared','historical','quant','scripts'):
        for path in (ROOT/directory).rglob('*.py'):
            if 'tests' in path.parts:continue
            for node in ast.walk(ast.parse(path.read_text('utf-8-sig'))):
                names=[a.name for a in node.names] if isinstance(node,ast.Import) else [node.module or ''] if isinstance(node,ast.ImportFrom) else []
                if any(n.split('.')[0] in {'sqlite3','_sqlite3','apsw','pysqlite3'} for n in names):found.append(str(path))
    assert found==[]


@pytest.mark.parametrize('module,name',[
    ('realtime.split_runtime.infra','SessionState'),('realtime.split_runtime.storage','ExceptionLog'),
    ('realtime.fit_archive.local','LocalArchive'),('realtime.fit_archive.writer','AsyncJournal'),
    ('realtime.intraday_quote_bars.l1_minute_wal','L1MinuteWal'),
    ('realtime.intraday_quote_bars.l1_loss_spool','L1LossSpool'),
    ('realtime.intraday_quote_bars.one_shot_gate','OneShotGate'),('realtime.runtime.ipc','DurableIpcBus')])
def test_legacy_persistence_cannot_be_enabled_by_environment(tmp_path,monkeypatch,module,name):
    monkeypatch.chdir(tmp_path);monkeypatch.setenv('QMT_ALLOW_SQLITE','1')
    with pytest.raises(RetiredStorage):getattr(importlib.import_module(module),name)()
    assert list(tmp_path.iterdir())==[]


def test_legacy_operational_entries_reject_before_reading_config(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    from realtime.split_runtime.service import main
    from realtime.maintenance.daily_qmt_backend import main as daily
    from realtime.maintenance.reset_realtime_state import reset_local_day
    # Frozen business oracles may leave their historical `scripts` namespace
    # cached in this verification interpreter. Test the actual candidate file;
    # a separate fresh-interpreter test covers normal package resolution.
    spec=importlib.util.spec_from_file_location('as5_candidate_split_observer',ROOT/'scripts/verify/split_acceptance_snapshot.py')
    observer=importlib.util.module_from_spec(spec);spec.loader.exec_module(observer)
    collect=observer.collect
    from realtime.split_runtime.exception_admin import review_one
    from realtime.standalone.archive_worker import main as archive_worker
    from realtime.fit_archive.cli import main as archive_cli
    from realtime.runtime.role_service import main as role_main,RealtimeRole
    assert Path(collect.__code__.co_filename).resolve()==(ROOT/'scripts/verify/split_acceptance_snapshot.py').resolve()
    for call in (lambda:main(['--config','missing']),lambda:daily([]),lambda:reset_local_day(tmp_path,'2026-12-04',tmp_path/'backup'),
                 lambda:collect(tmp_path),archive_worker,archive_cli):
        with pytest.raises(RetiredStorage):call()
    with pytest.raises(ValueError):review_one({},lane='l1',incident_id='a'*32,reviewer='operator')
    assert role_main(['--role',RealtimeRole.QMT_SOURCE.value,'--check'])==2
    assert list(tmp_path.iterdir())==[]


def test_supported_import_graph_rejects_sqlite_in_fresh_interpreter():
    code='''import importlib,importlib.abc,sys
class Block(importlib.abc.MetaPathFinder):
 def find_spec(self,name,path=None,target=None):
  if name.split('.')[0] in {'sqlite3','_sqlite3','apsw','pysqlite3'}:raise RuntimeError(name)
sys.meta_path.insert(0,Block())
for name in ['realtime.standalone.runtime','realtime.cluster.worker','realtime.async_storage.worker',
 'realtime.async_storage.__main__','realtime.split_runtime.exception_admin','realtime.split_runtime.l2_audit_store',
 'realtime.maintenance.daily_qmt_backend','realtime.maintenance.preopen_cache','realtime.maintenance.reset_realtime_state',
 'scripts.verify.split_acceptance_snapshot']:importlib.import_module(name)
assert not any(n.split('.')[0] in {'sqlite3','_sqlite3','apsw','pysqlite3'} for n in sys.modules)
'''
    result=subprocess.run([sys.executable,'-c',code],cwd=ROOT,capture_output=True,timeout=20,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
    assert result.returncode==0,result.stderr.decode(errors='replace')


def test_enabling_async_storage_cannot_ignore_old_publication_state(tmp_path):
    from realtime.standalone.runtime import Standalone
    old=tmp_path/'realtime-split/2026-12-03/l1.sqlite3';old.parent.mkdir(parents=True);old.write_bytes(b'old state remains read-only')
    with pytest.raises(RetiredStorage,match='fresh native/PG runtime root'):
        Standalone(dict(root=tmp_path,async_storage=dict(enabled=True)),('',''),storage_dsn='postgresql://not-contacted')
    assert old.read_bytes()==b'old state remains read-only' and not (tmp_path/'l1-store').exists()
