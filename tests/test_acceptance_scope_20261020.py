import json
from datetime import datetime
import pytest
from scripts.verify import monitor_acceptance_window as m


def profile():
    return dict(schema='acceptance_g00.v3',trade_date='2026-10-20',plan='morning',
                approval_reference='user-20261020-readonly-AM',timezone='Asia/Shanghai',
                symbol='600900.SH',start='2026-10-20T09:15:00+08:00',end='2026-10-20T11:30:00+08:00',
                limits=dict(max_connections=4,max_bytes=4*m.GIB,min_free_bytes=5*m.GIB,max_wall_seconds=8100),
                forecast_persisted_bytes_per_second=200000,forecast_evidence='prior bounded run',
                subscriptions={'l1':['601318.SH','600900.SH'],'l2':['600900.SH']},
                expected_subscription_count=5,component_profile_id='approved',
                components={u:'a'*40 for u in m.RESIDENTS})


def test_profile_binds_exact_scope_not_legacy_32(tmp_path):
    p=profile(); path=tmp_path/'profile.json';path.write_text(json.dumps(p))
    now=datetime.fromisoformat('2026-10-20T09:10:00+08:00').timestamp()
    assert m.validate_profile(path,'2026-10-20','morning',now=now)['symbol']=='600900.SH'
    p['symbol']='601318.SH';path.write_text(json.dumps(p))
    with pytest.raises(m.BudgetStop,match='profile_target'):
        m.validate_profile(path,'2026-10-20','morning',now=now)


def test_component_binding_rejects_mismatch_and_missing_scope():
    p=profile(); value={'subscriptions':p['subscriptions'],
        'formal':{'component_release_profile':{'profile_id':'approved','components':p['components']}},
        'states':{u:{'release':'a'*40} for u in m.RESIDENTS}}
    m.current_profile_gate(value,p)
    value['states'][m.RESIDENTS[0]]['release']='b'*40
    with pytest.raises(m.BudgetStop,match='component_release_mismatch'):m.current_profile_gate(value,p)


def test_profile_rejects_counter_or_date_mismatch(tmp_path):
    p=profile();p['expected_subscription_count']=32
    path=tmp_path/'profile.json';path.write_text(json.dumps(p))
    with pytest.raises(m.BudgetStop,match='source_subscription_count'):
        m.validate_profile(path,'2026-10-20','morning',now=datetime.fromisoformat(p['start']).timestamp())
