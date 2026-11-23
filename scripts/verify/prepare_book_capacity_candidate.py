"""Fail-closed offline book release preparation. No SSH, service control or deploy."""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET

from scripts.verify.freeze_l2_hotpath_baseline import PROTECTED, git


BOOK_FILES=frozenset("realtime/runtime/"+name+".py" for name in (
    "book_capacity","book_ledger","book_partition","book_bounded_queue","book_dispatcher",
    "book_partition_worker","book_ownership","book_gateway","book_resources","book_recovery","book_profile"))
PROTECTED_UNITS=frozenset(
    [f"data-platform-original-{route}-{replica}.service" for route in ("quote","l2quote","order","transaction") for replica in range(2)]
    +[f"data-platform-realtime-{role}.service" for role in ("qmt-source","qmt-datacenter","raw-worker")])
DERIVED_EXISTING=frozenset(("data-platform-realtime-l2-worker.service","data-platform-realtime-l2-worker-replica.service",
                            "data-platform-stream-book-0.service","data-platform-stream-book-1.service"))


def matrix_cases():
    return tuple((stocks,mode,load,round_) for stocks in (50,100,300,1000)
                 for mode in ("off","counter","trace")
                 for load in ("steady","burst","two_times_peak","n_minus_one","recovery","slow_clients")
                 for round_ in range(1,6))


def aggregate_matrix(candidate,rows):
    if not isinstance(rows,list) or len(rows)>len(matrix_cases()): raise ValueError("matrix_row_budget")
    expected=set(matrix_cases());seen=set();reasons=[]
    for row in rows:
        if not isinstance(row,dict) or type(row.get("stocks")) is not int or type(row.get("round")) is not int:
            raise ValueError("matrix_case_identity")
        key=tuple(row.get(name) for name in ("stocks","mode","load","round"))
        if key not in expected or key in seen: raise ValueError("matrix_duplicate_or_unknown_case")
        seen.add(key)
        if row.get("candidate_commit")!=candidate: reasons.append("candidate_mismatch")
        ledger=row.get("ledger",{})
        if (row.get("functional_verdict")!="PASS" or row.get("strict_verdict")!="PASS"
            or ledger.get("integrity_verdict")!="PASS" or type(ledger.get("ge_1ms")) is not int or ledger["ge_1ms"]!=0
            or type(ledger.get("samples")) is not int or ledger["samples"]<1):
            reasons.append("failed_or_unverified_case")
        if row.get("scope")!="actual_localhost_multiprocess_IPC_and_public_WS": reasons.append("not_actual_public_pipeline")
        if row.get("generator_late",1)!=0 or row.get("errors"):
            reasons.append("generator_or_case_error")
        if key[2] in ("n_minus_one","recovery","slow_clients") and row.get("fault_witness_verified") is not True:
            reasons.append("fault_witness_missing")
    missing=sorted(expected-seen)
    verdict="FAIL" if reasons else "UNVERIFIED" if missing else "PASS"
    return dict(schema="book-capacity-matrix.v1",candidate_commit=candidate,verdict=verdict,
                required_cases=len(expected),completed_cases=len(seen),missing_cases=missing,
                reasons=sorted(set(reasons)),results=rows,deployment_allowed=False)


def evaluate_receipts(candidate,receipts):
    def matching(name,schema):
        value=receipts.get(name,{})
        return value if isinstance(value,dict) and value.get("candidate_commit")==candidate and value.get("schema")==schema else {}
    algorithm=matching("algorithm","l2-algorithm-comparison.v1")
    observer=matching("observer","book-observer-comparison.v1")
    capacity=matching("capacity_matrix","book-capacity-matrix.v1")
    public=matching("public_population","book-capacity-result.v1")
    regression=matching("regression","book-regression.v1")
    resource=matching("resources","book-resource-assessment.v1")
    recovery=matching("recovery","book-recovery-assessment.v1")
    protection=matching("protection","book-protection.v1")
    ledger=public.get("ledger",{})
    matrix_verified=False
    if isinstance(capacity.get("results"),list):
        try: matrix_verified=aggregate_matrix(candidate,capacity["results"])["verdict"]=="PASS"
        except (ValueError,TypeError): pass
    checks=dict(
        algorithm=(algorithm.get("payload_verdict")==algorithm.get("strict_apply_verdict")=="PASS"
                   and algorithm.get("qualifying_sample_size") is True and algorithm.get("matrix_complete") is True),
        observer=(observer.get("verdict")=="PASS" and observer.get("full_public_path") is True and observer.get("rounds")==5),
        capacity_matrix=(matrix_verified and capacity.get("verdict")=="PASS" and capacity.get("required_cases")==len(matrix_cases())
                         and capacity.get("completed_cases")==len(matrix_cases()) and not capacity.get("missing_cases") and not capacity.get("reasons")),
        public_population=(public.get("scope")=="actual_localhost_multiprocess_IPC_and_public_WS"
                           and public.get("functional_verdict")==public.get("strict_verdict")=="PASS"
                           and ledger.get("integrity_verdict")=="PASS" and type(ledger.get("ge_1ms")) is int and ledger["ge_1ms"]==0
                           and type(ledger.get("samples")) is int and ledger["samples"]>0
                           and public.get("replicas")==2 and not public.get("errors") and public.get("generator_late")==0),
        regression=(regression.get("verdict")=="PASS" and type(regression.get("passed")) is int and regression["passed"]>0
                    and regression.get("failed")==0 and regression.get("errors")==0 and regression.get("skipped")==0
                    and regression.get("clean_lf_copy") is True),
        resources=resource.get("verdict")=="PASS" and not resource.get("reasons"),
        recovery=(recovery.get("verdict")=="PASS" and recovery.get("fencing_verified") is True
                  and recovery.get("checkpoint_compatible") is True and recovery.get("cursor_no_regression") is True
                  and recovery.get("n_minus_one_measured") is True),
        protection=protection.get("verdict")=="PASS" and protection.get("original_four_fault_isolation") is True)
    return dict(schema="book-candidate-preparation.v1",candidate_commit=candidate,checks=checks,
                blockers=[name for name,passed in checks.items() if not passed],local_receipts_pass=all(checks.values()),
                deployment_allowed=False,g00_passed=False,
                required_on_site=["explicit_window_and_cutoff","global_deployment_lock","fresh_exact_protected_baseline",
                                  "per_component_old_config_and_rollback","real_calendar_and_market_acceptance"],
                forbidden=["source_restart","datacenter_restart","raw_writer_restart","original_gateway_change",
                           "global_release_switch","subscription_change","nginx_change","dependency_upgrade"])


def audit(root,baseline,candidate):
    tracked=git(root,"ls-tree","-r","--name-only","-z",baseline).split("\0")
    changed={name for name in git(root,"diff","--name-only","-z",baseline,candidate).split("\0") if name}
    frozen={name for name in tracked if name and any(name==prefix or name.startswith(prefix)
            for prefix in (*PROTECTED,"realtime/fast_ingress/"))}
    if not frozen: raise ValueError("frozen_set_required")
    conflicts=list(sorted(changed & frozen))
    for name in changed:
        if name not in BOOK_FILES and name!="realtime/streaming/l2_fit.py" and not name.startswith(("tests/","realtime/tests/","scripts/verify/","docs/")):
            conflicts.append("unapproved_diff:"+name)
    for name in ("realtime/runtime/live_stages.py","realtime/runtime/role_service.py","realtime/ws_gateway/app.py"):
        if git(root,"show",baseline+":"+name)!=git(root,"show",candidate+":"+name):
            conflicts.append("shared_original_assembly_changed:"+name)
    return dict(schema="book-protection.v1",candidate_commit=candidate,baseline=baseline,
                frozen_files=len(frozen),verdict="FAIL" if conflicts else "PASS",conflicts=conflicts,
                original_four_fault_isolation=False,
                limitation="Static protection does not replace localhost fault isolation or fresh production evidence")


def protection_receipt(root,baseline,candidate,junit_path):
    report=audit(root,baseline,candidate)
    passed=False
    if junit_path is not None:
        path=Path(junit_path)
        if not path.is_file() or path.stat().st_size>64*1024**2: raise ValueError("fault_junit_budget")
        root_xml=ET.parse(path).getroot()
        matches=[case for case in root_xml.iter("testcase")
                 if case.attrib.get("name")=="test_original_four_ws_fault_isolation_uses_only_local_children"]
        passed=(len(matches)==1 and not any(matches[0].find(name) is not None for name in ("failure","error","skipped")))
    report["original_four_fault_isolation"]=passed
    report["fault_isolation_junit_sha256"]=(hashlib.sha256(Path(junit_path).read_bytes()).hexdigest()
                                              if passed else None)
    report["verdict"]="PASS" if report["verdict"]=="PASS" and passed else "FAIL"
    report["limitation"]="Local child-process fault isolation; no production or shared-host failure injection"
    return report


def read_json(path,limit=16*1024**2):
    path=Path(path)
    if not path.is_file() or path.stat().st_size>limit: raise ValueError("receipt_file_budget")
    with path.open("rb") as source:
        body=source.read(limit+1)
    if len(body)>limit: raise ValueError("receipt_file_budget")
    return json.loads(body)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository",type=Path,required=True)
    parser.add_argument("--baseline",required=True)
    parser.add_argument("--candidate",required=True)
    parser.add_argument("--receipt-manifest",type=Path,required=True)
    parser.add_argument("--fault-isolation-junit",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args(argv)
    if args.output.exists(): raise ValueError("new_output_required")
    for sha in (args.baseline,args.candidate):
        if re.fullmatch(r"[a-f0-9]{40}",sha) is None: raise ValueError("full_sha_required")
    if git(args.repository,"rev-parse","HEAD")!=args.candidate or git(args.repository,"status","--porcelain"):
        raise ValueError("fixed_clean_candidate_required")
    manifest=read_json(args.receipt_manifest)
    if not isinstance(manifest,dict) or len(manifest)>8: raise ValueError("receipt_manifest_budget")
    receipts={}
    for name,descriptor in manifest.items():
        if not isinstance(descriptor,dict) or set(descriptor)!={"path","sha256"}: raise ValueError("receipt_descriptor")
        path=Path(descriptor["path"])
        if not path.is_absolute(): path=args.receipt_manifest.resolve().parent/path
        if path.stat().st_size>16*1024**2: raise ValueError("receipt_file_budget")
        if hashlib.sha256(path.read_bytes()).hexdigest()!=descriptor["sha256"]: raise ValueError("receipt_hash_mismatch")
        receipts[name]=read_json(path)
    receipts["protection"]=protection_receipt(args.repository,args.baseline,args.candidate,args.fault_isolation_junit)
    report=evaluate_receipts(args.candidate,receipts)
    report["static_protection"]=receipts["protection"]
    if report["static_protection"]["verdict"]!="PASS":
        report["local_receipts_pass"]=False;report["blockers"].append("static_protection")
    with args.output.open("x",encoding="utf-8") as handle: json.dump(report,handle,ensure_ascii=False,indent=2)
    print(json.dumps(dict(candidate=args.candidate,blockers=report["blockers"],deployment_allowed=False)))
    return 0 if report["local_receipts_pass"] else 1


if __name__=="__main__": raise SystemExit(main())
