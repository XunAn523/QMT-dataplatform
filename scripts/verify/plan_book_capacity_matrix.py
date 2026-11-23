"""Plan all offline capacity cases or aggregate explicitly pinned case receipts.

Never starts processes or supplies fake fault witnesses. Missing cases remain
UNVERIFIED; production acceptance cannot be synthesized from this plan.
"""
import argparse
import hashlib
import json
from pathlib import Path

from scripts.verify.prepare_book_capacity_candidate import aggregate_matrix, matrix_cases, read_json
from scripts.verify.freeze_l2_hotpath_baseline import git


def plan(candidate):
    return dict(schema="book-capacity-matrix-plan.v1",candidate_commit=candidate,production_operations="none",
        cases=[dict(index=index,stocks=stocks,mode=mode,load=load,round=round_,
                    receipt_name=f"stocks-{stocks}-{mode}-{load}-round-{round_}.json")
               for index,(stocks,mode,load,round_) in enumerate(matrix_cases())],
        run_budgets=dict(max_wall_seconds=1800,max_evidence_bytes=4*1024**3,min_free_bytes=5*1024**3),
        policy="Advance stock scale only after prior required cases pass; fault witnesses must be actual",
        deployment_allowed=False)


def aggregate_files(candidate,manifest_path):
    manifest_path=Path(manifest_path)
    manifest=read_json(manifest_path)
    if not isinstance(manifest,list) or len(manifest)>len(matrix_cases()): raise ValueError("matrix_manifest_budget")
    rows=[]
    for descriptor in manifest:
        if not isinstance(descriptor,dict) or set(descriptor)!={"path","sha256","stocks","mode","load","round"}:
            raise ValueError("matrix_descriptor")
        path=Path(descriptor["path"])
        if not path.is_absolute(): path=manifest_path.resolve().parent/path
        if path.stat().st_size>16*1024**2: raise ValueError("case_receipt_budget")
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        if digest!=descriptor["sha256"]: raise ValueError("case_receipt_hash")
        row=read_json(path)
        for name in ("stocks","mode","load","round"):
            if name in row and row[name]!=descriptor[name]: raise ValueError("case_label_mismatch")
        row={**row,**{name:descriptor[name] for name in ("stocks","mode","load","round")}}
        # Labels identify slots; they never confer missing fault verification.
        rows.append({key:row[key] for key in (
            "stocks","mode","load","round","candidate_commit","scope","functional_verdict","strict_verdict",
            "ledger","generator_late","errors","fault_witness_verified") if key in row})
    return aggregate_matrix(candidate,rows)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--manifest",type=Path)
    args=parser.parse_args(argv)
    if args.output.exists(): raise ValueError("new_output_required")
    if git(args.repository,"status","--porcelain"): raise ValueError("fixed_clean_candidate_required")
    sha=git(args.repository,"rev-parse","HEAD")
    report=aggregate_files(sha,args.manifest) if args.manifest else plan(sha)
    with args.output.open("x",encoding="utf-8") as handle: json.dump(report,handle,ensure_ascii=False,indent=2)
    print(json.dumps(dict(candidate=sha,mode="aggregate" if args.manifest else "plan",verdict=report.get("verdict","NOT_EXECUTED"),deployment_allowed=False)))
    return 0 if not args.manifest or report["verdict"]=="PASS" else 1


if __name__=="__main__": raise SystemExit(main())
