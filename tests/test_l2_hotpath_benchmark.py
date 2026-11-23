import pytest

from scripts.verify.benchmark_l2_hotpath import run_case, benchmark, main


@pytest.mark.parametrize("mode", ["off","counter","trace"])
def test_local_pipeline_has_exact_output_and_no_production_scope(mode):
    report = run_case(mode=mode,samples=10,warmup=2)
    assert report["summary"]["samples"] == 10
    assert len(report["output_sha256"]) == 64
    if mode != "off": assert report["probe"]["invalid"] == 0
    if mode == "counter": assert report["probe"]["traces"] == []
    assert report["gc_before"]["gc_guard_active"] == 1
    assert report["gc_after"]["gc_automatic_enabled"] == 0


def test_all_three_modes_keep_identical_business_output():
    report = benchmark(samples=10,warmup=2,rounds=1,max_seconds=10)
    assert report["functional_verdict"] == "PASS"
    assert report["public_hotpath_verdict"] == "UNVERIFIED"
    assert report["production_operations"] == "none"


@pytest.mark.parametrize("kwargs", [{"samples":0},{"samples":10001},{"mode":"remote"},{"depth":4097}])
def test_budgets_rejected(kwargs):
    arguments = {"mode":"off", **kwargs}
    with pytest.raises(ValueError):
        run_case(**arguments)


def test_existing_output_is_not_overwritten(tmp_path):
    target = tmp_path / "existing.json"
    target.write_text("original")
    with pytest.raises(ValueError,match="new_output"):
        main(["--output",str(target),"--samples","1"])
    assert target.read_text() == "original"
