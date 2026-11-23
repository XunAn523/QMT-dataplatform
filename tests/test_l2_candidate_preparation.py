import copy
import pytest
from scripts.verify.prepare_l2_hotpath_candidate import algorithms_ok,observer_ok,junit_ok,main,RUNTIME_ALLOWLIST


def test_book_presend_observer_is_explicitly_scoped_but_original_and_dependency_files_are_not():
    assert "realtime/ws_gateway/app.py" in RUNTIME_ALLOWLIST
    assert "realtime/legacy_compat/app.py" not in RUNTIME_ALLOWLIST
    assert "realtime/providers/qmt/real_binding.py" not in RUNTIME_ALLOWLIST
    assert "pyproject.toml" not in RUNTIME_ALLOWLIST


def good_algorithm():
    return dict(schema="l2-algorithm-comparison.v1",matrix_complete=True,qualifying_sample_size=True,
        candidate_commit="b"*40,baseline_commit="a"*40,candidate_working_tree="",baseline_working_tree="",
        payload_verdict="PASS",strict_apply_verdict="PASS",rows=[
            dict(depth=d,scenario=s,round=i,version=v,payload_match=True,measured_count=10000,wall={"ge_1ms":0})
            for d in (10,100,1000,4096) for s in ("snapshot","mixed_zero","new_delete","order_cancel","calibration")
            for i in range(1,6) for v in ("baseline","candidate")])


def test_algorithm_receipt_cannot_be_replaced_by_one_good_p99_or_short_sample():
    report=good_algorithm()
    assert algorithms_ok(report)
    report["rows"][-1]["wall"]["ge_1ms"]=1
    assert not algorithms_ok(report)
    for field,value in (("rows",report["rows"][:1]),("qualifying_sample_size",False),("matrix_complete",False)):
        bad=good_algorithm();bad[field]=value
        assert not algorithms_ok(bad)


def test_observer_requires_every_mode_every_round_and_zero_strict_violation():
    report=dict(schema="offline-worker-hotpath-benchmark.v1",samples=10000,warmup=200,
        probe_configuration="worker_and_book_ring_full_hotpath",
        candidate_commit="b"*40,candidate_working_tree="",
        functional_verdict="PASS",observer_gate="PASS",strict_worker_cycle="PASS",
        cases=[dict(round=i,mode=m,summary={"ge_1ms":0}) for i in range(1,6) for m in ("off","counter","trace")])
    assert observer_ok(report)
    report["cases"][-1]["summary"]["ge_1ms"]=1
    assert not observer_ok(report)
    assert not observer_ok(None)


def test_fixed_candidate_cannot_borrow_old_pass_receipt():
    report=good_algorithm()
    assert algorithms_ok(report,candidate="b"*40,baseline="a"*40)
    assert not algorithms_ok(report,candidate="c"*40,baseline="a"*40)
    report["candidate_working_tree"]=" M realtime/streaming/l2_fit.py"
    assert not algorithms_ok(report)


def test_linux_full_regression_not_replaceable_with_skips_or_collection_error(tmp_path):
    path=tmp_path/"junit.xml"
    path.write_text('<testsuite>'+('<testcase/>'*1300)+'</testsuite>')
    assert junit_ok(path)
    path.write_text('<testsuite>'+('<testcase/>'*1300)+'<testcase><skipped/></testcase></testsuite>')
    assert not junit_ok(path)
    path.write_text('<testsuite><testcase><error/></testcase></testsuite>')
    assert not junit_ok(path)


def test_cli_preserves_existing_bundle(tmp_path):
    path=tmp_path/"bundle.json";path.write_text("preserved")
    with pytest.raises(ValueError,match="new_output"):
        main(["--repository",str(tmp_path),"--baseline","a"*40,"--candidate","b"*40,
              "--approved-profile",str(tmp_path/"profile.json"),"--output",str(path)])
    assert path.read_text()=="preserved"


@pytest.mark.parametrize('changed,expected', [
    ('docs/realtime/中文验收方案.md', 'PASS'),
    ('docs/realtime/中文\n换行验收.md', 'PASS'),
    ('realtime/legacy_compat/中文\n网关.py', 'FAIL'),
    ('unapproved/中文配置.py', 'FAIL'),
])
def test_protection_audit_reads_git_paths_without_quoting_or_line_splitting(monkeypatch, tmp_path, changed, expected):
    import json
    from scripts.verify import prepare_l2_hotpath_candidate as module
    frozen = 'realtime/legacy_compat/中文\n网关.py'
    classes = '\n'.join(f'class {name}: pass' for name in
                        ('QmtSourceLivePublisher', 'RawLivePersistenceWorker', 'BarLiveWorker', 'CheckpointLiveWorker'))

    def fake_git(root, *args):
        if args[0] == 'show':
            return classes
        paths = [frozen] if args[0] == 'ls-tree' else [changed]
        return ('\0'.join(paths) + '\0' if '-z' in args
                else '\n'.join(json.dumps(path, ensure_ascii=True) for path in paths))

    monkeypatch.setattr(module, 'git', fake_git)
    report = module.protected_audit(tmp_path, 'a' * 40, 'b' * 40)
    assert report['verdict'] == expected
    assert report['frozen_file_count'] == 1
    if changed == frozen:
        assert frozen in report['conflicts']
