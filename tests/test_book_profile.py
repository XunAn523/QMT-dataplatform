from copy import deepcopy
import pytest
from realtime.runtime.book_profile import validate_profile,assemble_shadow,release_plan
from realtime.runtime.book_partition import RouteTable
from realtime.runtime.book_resources import FIELDS
from realtime.runtime.book_capacity import METRICS


def profile():
    routes=RouteTable(1,{'600000.SH':0},partitions=1)
    identity=dict(candidate_commit='a'*40,hardware_sha256='b'*64,topology_sha256='c'*64,
                  route_sha256=routes.sha256,fixture_sha256='d'*64)
    capacity=dict(schema='book-capacity-profile.v1',**identity,issued_at_utc_ns=1,valid_until_utc_ns=100,
                  symbols=['600000.SH'],limits=dict.fromkeys(METRICS,100))
    budget=dict.fromkeys(FIELDS,1);budget.update(partitions=1,replicas=2,connection_queue_bytes=100000)
    return dict(schema='book-private-profile.v1',enabled=False,candidate_commit='a'*40,
        routes=routes.document(),capacity=capacity,identity=identity,resources=budget,
        queues=dict(max_items=4,max_bytes=100000,max_age_ns=999999),max_connections=1,
        mode='counter',state_namespace='trial-1',host_scope='single_host_local_filesystem')


def test_disabled_profile_allocates_no_runtime_state():
    value=profile()
    assert validate_profile(value,now_utc_ns=2).sha256==value['identity']['route_sha256']
    assert assemble_shadow(value,now_utc_ns=2) is None
    value['enabled']=True
    with pytest.raises(ValueError,match='shadow_only'): assemble_shadow(value,now_utc_ns=2)


def test_shadow_has_no_owner_or_public_authority():
    value=profile();value['enabled']=True
    assembly=assemble_shadow(value,now_utc_ns=2,allow_local_shadow=True)
    assert len(assembly['workers'])==2
    assert all(worker.lease is None for worker in assembly['workers'])
    assert assembly['gateway'].owners=={}


@pytest.mark.parametrize('change',[lambda p:p.update(enabled='false'),
    lambda p:p['resources'].update(partitions=2),lambda p:p['identity'].update(candidate_commit='f'*40),
    lambda p:p.update(state_namespace='../shared'),lambda p:p.update(host_scope='network_fs'),
    lambda p:p.update(max_connections=2)])
def test_malformed_or_mismatched_profile_refuses_state_allocation(change):
    value=profile();change(value)
    with pytest.raises(ValueError): validate_profile(value,now_utc_ns=2)


def test_release_plan_contains_only_new_derived_units_and_no_activation():
    plan=release_plan(profile(),now_utc_ns=2)
    assert plan['deployment_allowed'] is False
    assert len(plan['components'])==4
    assert all(row['unit'].startswith('data-platform-book-private-') for row in plan['components'])
    assert all(row['release']=='/opt/data-platform/releases/'+'a'*40 for row in plan['components'])
    assert plan['prohibited_actions']
