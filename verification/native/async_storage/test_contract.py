import copy
import json
from pathlib import Path
import pytest
from verification.native.async_storage.as0 import ROOT, inventory, validate_contract

C=json.loads(Path(__file__).with_name('contract.json').read_text())

def test_frozen_contract():
    validate_contract(C)

def test_every_sqlite_entry_has_a_concrete_migration_and_tests():
    m=json.loads(Path(__file__).with_name('migration_map.json').read_text())
    paths=[p for g in m['groups'] for p in g['paths']]
    assert len(paths)==len(set(paths))
    assert set(paths)=={v['path'] for v in inventory()['sqlite']}
    for group in m['groups']:
        assert group['barrier'] and group['recovery'] and group['target']
        assert group['stage'] in {'AS3','AS4','AS5'}
        assert group['tests'] and all((ROOT/p).is_file() for p in group['tests'])

@pytest.mark.parametrize('mutation', ['admission','ordering','unknown','publication','segment','checkpoint','queue','consumers'])
def test_reject_unsafe_contract(mutation):
    c=copy.deepcopy(C)
    if mutation=='admission':c['admission_is_durable']=True
    elif mutation=='ordering':c['completion_order_is_business_order']=True
    elif mutation=='unknown':c['unknown_requires_reconciliation']=False
    elif mutation=='publication':c['reserved_publication_restart']='resend'
    elif mutation=='segment':c['limits']['physical_segment_bytes']=c['limits']['request_bytes']
    elif mutation=='checkpoint':c['journal']['checkpoint_fields'][-1][1]-=1
    elif mutation=='queue':c['limits']['queue_bytes']=c['limits']['pool_bytes']+1
    else:c['mock']['business_consumers']=100
    with pytest.raises(AssertionError):validate_contract(c)
