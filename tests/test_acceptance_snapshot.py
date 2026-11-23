"""The production checkout may be a narrow release, not the tooling branch."""
import ast
import json
from pathlib import Path

from scripts.verify import monitor_acceptance_window as monitor


def test_remote_snapshot_runs_without_checkout_or_installed_platform_imports():
    # The deployed bars release lacks roll_checkpoint_recovery.  Reproduce the
    # import surface before attempting any remote process or market connection.
    source = monitor.REMOTE.split("<<'PY'\n", 1)[1].rsplit("\nPY", 1)[0]
    imports = [node for node in ast.walk(ast.parse(source))
               if isinstance(node, (ast.Import, ast.ImportFrom))]
    modules = [node.module if isinstance(node, ast.ImportFrom) else alias.name
               for node in imports for alias in (node.names if isinstance(node, ast.Import) else [None])]
    assert all(not name.startswith(('deploy.', 'realtime.', 'scripts.')) for name in modules)
    assert 'cd /home/xuanling/data-platform-acceptance' not in monitor.REMOTE


def test_snapshot_inventory_covers_37_units_and_11_protected():
    from scripts.verify import acceptance_snapshot as snapshot
    assert len(snapshot.RESIDENTS) == len(set(snapshot.RESIDENTS)) == 37
    assert len(snapshot.PROTECTED) == 11
    assert set(snapshot.PROTECTED) <= set(snapshot.RESIDENTS)


def test_process_state_filters_credentials_and_detects_restart(tmp_path, monkeypatch):
    from scripts.verify import acceptance_snapshot as snapshot
    proc = tmp_path/'42'
    proc.mkdir()
    (proc/'environ').write_bytes(b'PASSWORD=secret\0PYTHONPATH=/release\0DATA_PLATFORM_REALTIME_RELEASE_COMMIT=' + b'a'*40 + b'\0')
    values = 'MainPID=42\nActiveState=active\nNRestarts=0\nExecMainStartTimestampMonotonic=123\n'
    monkeypatch.setattr(snapshot, 'PROC', tmp_path)
    calls = []
    def command(*args):
        calls.append(args)
        return 'unit fixture\n' if args[1] == 'cat' else values
    result = snapshot.process_state('fixture.service', command=command)
    assert result['release'] == 'a'*40
    assert 'PASSWORD' not in json.dumps(result) and 'secret' not in json.dumps(result)
    assert 'unit_sha256' in result
    assert len([c for c in calls if c[1]=='show']) == 2
    count = 0
    def changed(*args):
        nonlocal count
        if args[1]=='cat': return 'unit fixture'
        count += 1
        return values if count == 1 else values.replace('MainPID=42','MainPID=43')
    import pytest
    with pytest.raises(RuntimeError, match='process_changed_during_snapshot'):
        snapshot.process_state('fixture.service', command=changed)


def test_latest_json_reads_only_tail_and_rejects_oversize(tmp_path):
    from scripts.verify import acceptance_snapshot as snapshot
    path=tmp_path/'samples.jsonl'
    path.write_bytes(b'x'*700000+b'\n{"latest":true}\n')
    assert snapshot.latest_json(path)=={'latest':True}
    path.write_bytes(b'x'*700000)
    import pytest
    with pytest.raises((ValueError, json.JSONDecodeError)):
        snapshot.latest_json(path)


def test_inventory_gate_rejects_same_count_replacement():
    from scripts.verify import acceptance_snapshot as snapshot
    import pytest
    good = dict(states=dict.fromkeys(snapshot.RESIDENTS), protected=list(snapshot.PROTECTED))
    monitor.inventory_gate(good)
    wrong = dict(good, states=dict(good['states']))
    wrong['states']['unexpected.service'] = wrong['states'].pop(snapshot.RESIDENTS[0])
    with pytest.raises(monitor.BudgetStop, match='resident_inventory'):
        monitor.inventory_gate(wrong)
    wrong = dict(good, protected=['unexpected.service', *snapshot.PROTECTED[1:]])
    with pytest.raises(monitor.BudgetStop, match='protected_inventory'):
        monitor.inventory_gate(wrong)
