import pytest
from realtime.split_runtime.book_reference import reason_class


@pytest.mark.parametrize('reason,category',[
    ('NATIVE_UNITS_UNVERIFIED','CONTRACT_UNVERIFIED'),
    ('NATIVE_UNITS_MISMATCH','CONTRACT_MISMATCH'),
    ('PRICE_GRID_UNVERIFIED','CONTRACT_UNVERIFIED'),
    ('price_grid_invalid','INPUT_PRICE_INVALID'),
    ('increment_contract_unverified','CONTRACT_UNVERIFIED'),
    ('trade_reference_side_mismatch','REFERENCE_UNVERIFIED'),
    ('order_reference_side_mismatch','REFERENCE_UNVERIFIED'),
    ('ambiguous_cancel_reference','REFERENCE_UNVERIFIED'),
    ('order_identity_reused','REFERENCE_UNVERIFIED'),
    ('book_state_time_unverified','STATE_TIME_UNVERIFIED'),
    ('checkpoint_policy_changed','RECOVERY_UNVERIFIED'),
])
def test_safety_causes_are_classified_without_claiming_a_market_root(reason,category):
    assert reason_class(reason)==category
