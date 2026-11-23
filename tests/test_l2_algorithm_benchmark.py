from time import monotonic
import pytest

from realtime.streaming.l2_fit import L2Fitter
from scripts.verify.benchmark_l2_algorithms import benchmark, inputs, run_case, main


@pytest.mark.parametrize("scenario", ["snapshot","mixed_zero","new_delete","order_cancel","calibration"])
def test_local_differential_payload_and_no_source_network(scenario):
    result = benchmark(L2Fitter,depths=(10,),scenarios=(scenario,),samples=8,warmup=2,rounds=1)
    assert result["payload_verdict"] == "PASS"
    assert result["qualifying_sample_size"] is False
    assert result["public_hotpath_verdict"] == "UNVERIFIED"
    assert len(result["rows"]) == 2


def test_capacity_insert_delete_and_deadline():
    result=run_case(L2Fitter,depth=4096,scenario="new_delete",samples=4,warmup=1,deadline=monotonic()+10)
    assert result["measured_count"] == 4
    with pytest.raises(TimeoutError):
        run_case(L2Fitter,depth=10,scenario="snapshot",samples=1,warmup=0,deadline=0)


@pytest.mark.parametrize("kwargs", [dict(samples=10001),dict(depths=(9999,)),dict(rounds=6),dict(max_seconds=601)])
def test_resource_bounds(kwargs):
    with pytest.raises(ValueError): benchmark(L2Fitter,**kwargs)


def test_cli_does_not_overwrite(tmp_path):
    output=tmp_path/"evidence.json"
    output.write_text("preserved")
    with pytest.raises(ValueError,match="new_output"):
        main(["--baseline",__file__,"--output",str(output)])
    assert output.read_text() == "preserved"
