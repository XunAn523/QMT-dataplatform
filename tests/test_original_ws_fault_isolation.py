from scripts.verify.verify_original_ws_fault_isolation import run


def test_original_four_ws_fault_isolation_uses_only_local_children():
    result=run()
    assert result['passed'] is True
    assert result['production_touched'] is False
    assert result['shared_source_or_host_failure_covered'] is False
    assert len(result['faults'])==5
    assert all(item['business_sequences'] for item in result['faults'])
