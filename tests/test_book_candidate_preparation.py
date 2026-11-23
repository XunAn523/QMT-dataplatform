import pytest
from scripts.verify.prepare_book_capacity_candidate import evaluate_receipts, matrix_cases, aggregate_matrix


def test_missing_receipts_never_allow_deployment():
    result=evaluate_receipts("a"*40,{})
    assert not result["local_receipts_pass"]
    assert result["deployment_allowed"] is False
    assert "capacity_matrix" in result["blockers"]


def test_matrix_has_unique_stocks_modes_loads_and_rounds():
    cases=matrix_cases()
    assert len(cases)==len(set(cases))
    assert {c[0] for c in cases}=={50,100,300,1000}
    assert {c[1] for c in cases}=={"off","counter","trace"}
    assert {c[2] for c in cases}=={"steady","burst","two_times_peak","n_minus_one","recovery","slow_clients"}
    assert {c[3] for c in cases}=={1,2,3,4,5}
    assert aggregate_matrix("a"*40,[])["verdict"]=="UNVERIFIED"


def test_duplicate_rows_and_old_candidate_are_rejected():
    row=dict(stocks=50,mode="off",load="steady",round=1,candidate_commit="b"*40,
             functional_verdict="PASS",strict_verdict="PASS",ledger=dict(integrity_verdict="PASS",ge_1ms=0))
    result=aggregate_matrix("a"*40,[row])
    assert result["verdict"]=="FAIL"
    assert "candidate_mismatch" in result["reasons"]
    with pytest.raises(ValueError): aggregate_matrix("b"*40,[row,row])


def test_local_functionality_receipts_do_not_replace_capacity_or_recovery():
    result=evaluate_receipts("a"*40,dict(regression=dict(schema="book-regression.v1",candidate_commit="a"*40,
        verdict="PASS",passed=100,failed=0,errors=0,skipped=0,clean_lf_copy=True)))
    assert result["checks"]["regression"]
    assert not result["checks"]["public_population"]
    assert not result["checks"]["recovery"]
    assert result["deployment_allowed"] is False


def test_forged_matrix_summary_without_actual_case_rows_is_rejected():
    matrix=dict(schema="book-capacity-matrix.v1",candidate_commit="a"*40,verdict="PASS",
                required_cases=len(matrix_cases()),completed_cases=len(matrix_cases()),missing_cases=[],reasons=[])
    assert not evaluate_receipts("a"*40,{"capacity_matrix":matrix})["checks"]["capacity_matrix"]


def test_matrix_planner_does_not_claim_execution_or_fault_witness():
    from scripts.verify.plan_book_capacity_matrix import plan,aggregate_files
    report=plan("a"*40)
    assert len(report["cases"])==360
    assert report["deployment_allowed"] is False
    assert all("fault_witness_verified" not in case for case in report["cases"])


def test_matrix_manifest_hash_is_required(tmp_path):
    import json
    from scripts.verify.plan_book_capacity_matrix import aggregate_files
    report=tmp_path/"case.json";report.write_text("{}",encoding="utf-8")
    manifest=tmp_path/"manifest.json"
    manifest.write_text(json.dumps([dict(path="case.json",sha256="0"*64,stocks=50,mode="off",load="steady",round=1)]),encoding="utf-8")
    with pytest.raises(ValueError,match="receipt_hash"): aggregate_files("a"*40,manifest)


def test_protection_receipt_requires_the_exact_passing_fault_test(tmp_path,monkeypatch):
    from scripts.verify import prepare_book_capacity_candidate as module
    monkeypatch.setattr(module,"audit",lambda *args:dict(schema="book-protection.v1",
        candidate_commit="a"*40,verdict="PASS",conflicts=[]))
    good=tmp_path/'good.xml'
    good.write_text('<testsuites><testsuite><testcase name="test_original_four_ws_fault_isolation_uses_only_local_children"/></testsuite></testsuites>',encoding='utf-8')
    result=module.protection_receipt(tmp_path,'b'*40,'a'*40,good)
    assert result['verdict']=='PASS' and result['original_four_fault_isolation'] is True
    bad=tmp_path/'bad.xml'
    bad.write_text('<testsuites><testsuite><testcase name="test_original_four_ws_fault_isolation_uses_only_local_children"><skipped/></testcase></testsuite></testsuites>',encoding='utf-8')
    assert module.protection_receipt(tmp_path,'b'*40,'a'*40,bad)['verdict']=='FAIL'
