import pytest

from realtime.control_plane.split_source_plan import SplitSourcePlan, SplitSide


def side(source_id, profile, resource, feeds):
    return SplitSide(source_id, profile, resource, frozenset(feeds))


def valid():
    return SplitSourcePlan(
        l1=side('qmt-l1', 'l1-profile', 'l1-owner-slot', {'l1_tick'}),
        l2=side('qmt-l2', 'l2-profile', 'l2-owner-slot', {'l2_quote', 'l2_order', 'l2_transaction'}),
        legacy_owner_active=False,
        account_ref='acct', datacenter_ref='dc',
    )


def test_valid_plan_has_distinct_resources():
    assert valid().l1.source_id == 'qmt-l1'


def test_plan_explicitly_records_shared_account_and_datacenter():
    plan = valid()
    shared = SplitSourcePlan(plan.l1, plan.l2, False, account_ref='acct', datacenter_ref='dc')
    assert shared.account_ref == 'acct'
    assert shared.datacenter_ref == 'dc'


@pytest.mark.parametrize('field', ['account_ref', 'datacenter_ref'])
def test_shared_upstream_reference_cannot_be_blank(field):
    plan = valid()
    args = {'account_ref': 'acct', 'datacenter_ref': 'dc'}
    args[field] = ' '
    with pytest.raises(ValueError):
        SplitSourcePlan(plan.l1, plan.l2, False, **args)


@pytest.mark.parametrize('change', ['legacy', 'profile', 'resource', 'feeds', 'identity'])
def test_rejects_unsafe_plan(change):
    plan = valid()
    l1, l2, legacy = plan.l1, plan.l2, False
    if change == 'legacy':
        legacy = True
    elif change == 'profile':
        l2 = side('qmt-l2', l1.profile, l2.resource, l2.feeds)
    elif change == 'resource':
        l2 = side('qmt-l2', l2.profile, l1.resource, l2.feeds)
    elif change == 'feeds':
        l1 = side('qmt-l1', l1.profile, l1.resource, {'l1_tick', 'l2_quote'})
    else:
        l2 = side('qmt', l2.profile, l2.resource, l2.feeds)
    with pytest.raises(ValueError):
        SplitSourcePlan(l1=l1, l2=l2, legacy_owner_active=legacy, account_ref='acct', datacenter_ref='dc')


@pytest.mark.parametrize('value', ['', ' ', None])
def test_rejects_missing_resource(value):
    with pytest.raises(ValueError):
        side('qmt-l1', 'l1-profile', value, {'l1_tick'})


@pytest.mark.parametrize('value', [None, 0, 'false'])
def test_legacy_owner_state_must_be_explicit_boolean_false(value):
    plan = valid()
    with pytest.raises(ValueError):
        SplitSourcePlan(plan.l1, plan.l2, value, account_ref='acct', datacenter_ref='dc')
