"""Read-only local candidate audit and NONEXECUTABLE deployment preparation.

Never runs SSH/systemctl, changes release pointers, creates timers or grants a
production window. PASS receipts are not inferred from a successful Git push.
"""
import argparse
import ast
import hashlib
import json
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as ET

from scripts.verify.freeze_l2_hotpath_baseline import PROTECTED

TARGETS=("data-platform-realtime-l2-worker.service","data-platform-realtime-l2-worker-replica.service",
         "data-platform-stream-book-0.service","data-platform-stream-book-1.service")
RUNTIME_ALLOWLIST=frozenset({"realtime/runtime/hotpath_probe.py","realtime/runtime/hotpath_timing_ring.py",
    "realtime/runtime/hotpath_runtime.py","realtime/runtime/live_stages.py","realtime/runtime/zmq_live_bus.py",
    "realtime/runtime/public_live_codec.py","realtime/runtime/role_service.py","realtime/streaming/l2_fit.py",
    "realtime/runtime/latency_attribution.py",
    "realtime/ws_gateway/app.py"})


def git(root,*args):
    return subprocess.check_output(["git","-C",str(root),*args],timeout=30).decode().strip()


def load(path):
    if path is None: return None
    path=Path(path)
    if not path.is_file() or path.stat().st_size>16*1024**2: raise ValueError("receipt_bounds")
    return json.loads(path.read_text(encoding="utf-8"))


def algorithms_ok(report,*,candidate=None,baseline=None):
    if not report or report.get("schema")!="l2-algorithm-comparison.v1": return False
    rows=report.get("rows",[])
    expected={(depth,scenario,round_no,version) for depth in (10,100,1000,4096)
              for scenario in ("snapshot","mixed_zero","new_delete","order_cancel","calibration")
              for round_no in range(1,6) for version in ("baseline","candidate")}
    actual={(r.get("depth"),r.get("scenario"),r.get("round"),r.get("version")) for r in rows}
    provenance=(report.get("candidate_working_tree")==report.get("baseline_working_tree")==""
        and re.fullmatch("[0-9a-f]{40}",report.get("candidate_commit", "")) is not None
        and re.fullmatch("[0-9a-f]{40}",report.get("baseline_commit", "")) is not None
        and (candidate is None or report.get("candidate_commit")==candidate)
        and (baseline is None or report.get("baseline_commit")==baseline))
    return (provenance and report.get("matrix_complete") is True and report.get("qualifying_sample_size") is True
            and len(rows)==len(expected) and actual==expected
            and all(r.get("payload_match") is True and r.get("measured_count",0)>=10000 for r in rows)
            and all(r.get("wall",{}).get("ge_1ms") == 0 for r in rows if r["version"]=="candidate")
            and report.get("payload_verdict")==report.get("strict_apply_verdict")=="PASS")


def observer_ok(report,*,candidate=None):
    if not report or report.get("schema")!="offline-worker-hotpath-benchmark.v1": return False
    cases=report.get("cases",[])
    return (report.get("probe_configuration")=="worker_and_book_ring_full_hotpath"
            and report.get("candidate_working_tree")==""
            and re.fullmatch("[0-9a-f]{40}",report.get("candidate_commit", "")) is not None
            and (candidate is None or report.get("candidate_commit")==candidate)
            and report.get("samples",0)>=10000 and report.get("warmup",0)>=200 and len(cases)==15
            and {(r.get("round"),r.get("mode")) for r in cases}=={(i,m) for i in range(1,6) for m in ("off","counter","trace")}
            and report.get("functional_verdict")==report.get("observer_gate")==report.get("strict_worker_cycle")=="PASS"
            and all(r.get("summary",{}).get("ge_1ms")==0 for r in cases))


def junit_ok(path):
    if path is None: return False
    root=ET.parse(path).getroot()
    cases=list(root.iter("testcase"))
    return len(cases)>=1300 and not any(list(case.iter(tag)) for case in cases for tag in ("failure","error","skipped"))


def protected_audit(root,baseline,candidate):
    # Git otherwise quotes non-ASCII/control characters; splitlines also
    # corrupts valid filenames containing newlines. Do not depend on local
    # core.quotepath settings to decide whether a protected file was changed.
    names=[name for name in git(root,"ls-tree","-r","--name-only","-z",baseline).split("\0") if name]
    changed={name for name in git(root,"diff","--name-only","-z",baseline,candidate).split("\0") if name}
    frozen=[name for name in names if any(name==prefix or name.startswith(prefix)
            for prefix in (*PROTECTED,"realtime/fast_ingress/"))]
    if not frozen: raise ValueError("missing_frozen_set")
    conflicts=sorted(changed.intersection(frozen))
    unexpected=[name for name in changed if name not in RUNTIME_ALLOWLIST and not
                name.startswith(("realtime/tests/","tests/","scripts/verify/","docs/"))]
    conflicts.extend("unexpected_runtime_or_dependency_diff:"+name for name in sorted(unexpected))
    # Shared live_stages.py changed, so prove the protected role classes' ASTs
    # separately rather than treating a whole-file change as a raw-role update.
    def classes(commit):
        tree=ast.parse(git(root,"show",commit+":realtime/runtime/live_stages.py"))
        protected={"QmtSourceLivePublisher","RawLivePersistenceWorker","BarLiveWorker","CheckpointLiveWorker"}
        return {node.name:ast.dump(node,include_attributes=False) for node in tree.body
                if isinstance(node,ast.ClassDef) and node.name in protected}
    before,after=classes(baseline),classes(candidate)
    if len(before)!=4 or before!=after: conflicts.append("shared_live_stages_protected_role_AST")
    return dict(frozen_file_count=len(frozen),conflicts=conflicts,
                protected_live_role_AST_match=before==after,verdict="FAIL" if conflicts else "PASS")


def prepare(root,baseline,candidate,approved,*,algorithm=None,observer=None,public=None,regression=None):
    root=Path(root).resolve()
    if any(re.fullmatch("[0-9a-f]{40}",sha or "") is None for sha in (baseline,candidate)):
        raise ValueError("full_sha_required")
    if git(root,"rev-parse","HEAD")!=candidate or git(root,"status","--porcelain"):
        raise ValueError("fixed_clean_candidate_required")
    components=approved.get("components",{})
    if len(components)!=37 or not set(TARGETS)<=set(components): raise ValueError("approved_37_component_profile_required")
    protection=protected_audit(root,baseline,candidate)
    public_ok=bool(public and public.get("schema")=="l2-hotpath-analysis.v1"
                   and public.get("overall")==public.get("full_population_verdict")=="PASS"
                   and public.get("candidate_commit")==candidate
                   and len(public.get("per_replica",{}))==2 and not public.get("population_reasons")
                   and all(stats.get("public_hotpath",{}).get("ge_1ms")==0
                           for stats in public.get("per_replica",{}).values()))
    checks=dict(protected_files=protection["verdict"]=="PASS",algorithm_matrix=algorithms_ok(algorithm,candidate=candidate,baseline=baseline),
                observer_five_rounds=observer_ok(observer,candidate=candidate),public_full_population=public_ok,
                linux_full_regression=junit_ok(regression))
    mapping={**components,**dict.fromkeys(TARGETS,candidate)}
    blockers=[name for name,ok in checks.items() if not ok]
    # These execution prerequisites cannot be signed by offline local tests.
    prerequisites=["fresh_server_exact_dropins_execstart_pid_start_nrestarts_release_backups",
        "approved_window_and_deployment_lock", "cold_recovery_peak_and_stable_replica_observation",
        "real_paced_three_feed_and_two_times_peak_capacity_with_public_T0_T9_witness",
        "whole_population_counter_provenance_and_per_connection_input_output_review"]
    return dict(schema="l2-predeployment-preparation.v1",candidate=candidate,baseline=baseline,
        production_operations="none",deployment_allowed=False,
        local_receipts_pass=all(checks.values()),checks=checks,blockers=blockers,
        protection=protection,proposed_component_release_mapping=mapping,proposed_targets=list(TARGETS),
        protected_components={name:sha for name,sha in components.items() if name not in TARGETS},
        immutable_release="/opt/data-platform/releases/"+candidate,
        runtime_profile=dict(schema="l2-hotpath-runtime.v1",release=candidate,
            root="/dev/shm/data-platform-l2-hotpath/"+candidate,capacity=4096,
            producers={"l2-s0-r0":candidate,"l2-s0-r1":candidate}),
        required_external_prerequisites=prerequisites,
        rollback=dict(status="REQUIRES_FRESH_CONFIG_CAPTURE_NOT_EXECUTABLE",
                      old_releases={unit:components[unit] for unit in TARGETS},
                      forbidden=["global_release_switch","source_restart","datacenter_restart","raw_writer_restart",
                                 "original_gateway_restart","cursor_rollback","evidence_cleanup"]),
        collection_preparation=dict(enabled=False,trade_date=None,requires_explicit_trade_date_and_calendar=True,
            connections_max=4,total_bytes=4*1024**3,min_free_bytes=5*1024**3,
            chunk_bytes=64*1024**2,chunk_seconds=300,max_reconnects=3,backoff_seconds=[10,20,30],
            symbol="600900.SH",timing_evidence_root="/dev/shm/data-platform-l2-hotpath/"+candidate),
        g00_receipt=False)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repository",type=Path,required=True)
    p.add_argument("--baseline",required=True)
    p.add_argument("--candidate",required=True)
    p.add_argument("--approved-profile",type=Path,required=True)
    p.add_argument("--algorithm",type=Path)
    p.add_argument("--observer",type=Path)
    p.add_argument("--public",type=Path)
    p.add_argument("--regression",type=Path)
    p.add_argument("--output",type=Path,required=True)
    args=p.parse_args(argv)
    if args.output.exists(): raise ValueError("new_output_required")
    report=prepare(args.repository,args.baseline,args.candidate,load(args.approved_profile),
                   algorithm=load(args.algorithm),observer=load(args.observer),public=load(args.public),regression=args.regression)
    with args.output.open("x",encoding="utf-8") as handle: json.dump(report,handle,ensure_ascii=False,indent=2)
    print(json.dumps(dict(candidate=args.candidate,checks=report["checks"],deployment_allowed=False)))
    return 0 if report["local_receipts_pass"] else 1


if __name__=="__main__": raise SystemExit(main())
