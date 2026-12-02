import hashlib
import json

import pytest

from verification.native.local_delivery.aggregate import chain
from verification.native.local_delivery.verify import digest, save


def fixture(tmp_path):
    reports={}
    for i in range(5):
        stage=f"LD{i}";root=tmp_path/stage;root.mkdir()
        proof=root/"proof.txt";proof.write_text("executed")
        plan=dict(stage=stage,scope="verifier_fixture",required_cases=["actual"],
            candidate_hash="a"*64,targets_hash="b"*64,input_hash="c"*64)
        evidence={k:plan[k] for k in ("candidate_hash","targets_hash","input_hash")}
        evidence.update(plan_hash=hashlib.sha256(json.dumps(plan,sort_keys=True,separators=(",",":")).encode()).hexdigest(),
            cases=[dict(id="actual",status="PASS",executed=1,artifacts=[dict(path="proof.txt",sha256=digest(proof))])])
        save(root/"plan.json",plan);save(root/"evidence.json",evidence)
        save(root/(stage+".result.json"),dict(stage=stage,status="PASS",candidate_hash="a"*64))
        reports[stage]=root
    return reports


def test_chain_revalidates_all_stages(tmp_path):
    assert len(chain(fixture(tmp_path)))==5


@pytest.mark.parametrize("fault",["missing","wrong_stage","candidate","failed","tamper"])
def test_chain_rejects_incomplete_or_mixed_evidence(tmp_path,fault):
    reports=fixture(tmp_path)
    if fault=="missing":del reports["LD4"]
    elif fault=="tamper":(reports["LD4"]/"proof.txt").write_text("modified")
    else:
        path=reports["LD3"]/"LD3.result.json";value=json.loads(path.read_text())
        key,new={"wrong_stage":("stage","LD2"),"candidate":("candidate_hash","d"*64),"failed":("status","FAIL")}[fault]
        value[key]=new;save(path,value)
    with pytest.raises(ValueError):chain(reports)

