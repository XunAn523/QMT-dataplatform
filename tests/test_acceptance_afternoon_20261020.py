"""Afternoon scope tests: offline only, no SDK or production connections."""
import json
from datetime import datetime
from unittest.mock import patch

import pytest

from scripts.verify import monitor_acceptance_window as m
from scripts.verify import monitor_afternoon_remainder as a


def afternoon_profile():
    return dict(schema='acceptance_g00.v3', trade_date='2026-10-20', plan='afternoon',
                approval_reference='user-20261020-now-to-1500-readonly', timezone='Asia/Shanghai',
                symbol='600900.SH', start='2026-10-20T13:00:00+08:00', end='2026-10-20T15:00:00+08:00',
                limits=dict(max_connections=4, max_bytes=4*m.GIB, min_free_bytes=5*m.GIB, max_wall_seconds=7200),
                forecast_persisted_bytes_per_second=200000, forecast_evidence='bounded prior run',
                subscriptions={'l1':['601318.SH','600900.SH'], 'l2':['600900.SH']},
                expected_subscription_count=5, component_profile_id='approved',
                components={u:'a'*40 for u in m.RESIDENTS})


def validate(tmp_path, p, now='2026-10-20T13:10:00+08:00'):
    path=tmp_path/'profile.json'; path.write_text(json.dumps(p))
    return m.validate_profile(path,'2026-10-20','afternoon',now=datetime.fromisoformat(now).timestamp())


def test_afternoon_works_before_1400_with_current_scope(tmp_path):
    assert validate(tmp_path,afternoon_profile())['symbol']=='600900.SH'


@pytest.mark.parametrize('start,end,wall',[
    ('12:59:00','15:00:00',7200), ('13:00:00','15:00:01',7200),
    ('13:00:00','15:00:00',7201),
])
def test_afternoon_refuses_extended_window(tmp_path,start,end,wall):
    p=afternoon_profile();p.update(start='2026-10-20T'+start+'+08:00',end='2026-10-20T'+end+'+08:00')
    p['limits']['max_wall_seconds']=wall
    with pytest.raises(m.BudgetStop,match='afternoon_scope'):validate(tmp_path,p)


@pytest.mark.parametrize('now',['2026-10-20T12:59:59+08:00','2026-10-20T15:00:00+08:00'])
def test_afternoon_no_prestart_or_after_deadline(tmp_path,now):
    with pytest.raises(m.BudgetStop,match='outside_approved_window'):validate(tmp_path,afternoon_profile(),now)


def test_afternoon_capacity_forecast_enforced(tmp_path):
    p=afternoon_profile();p['forecast_persisted_bytes_per_second']=1000000
    with pytest.raises(m.BudgetStop,match='capacity_forecast_exceeds_budget'):validate(tmp_path,p)


def test_afternoon_wrapper_uses_shared_collector_without_network():
    with patch.object(a,'run_window',return_value=0) as run:
        assert a.main(['--output','unused'])==0
    assert run.call_args.args[0]==['--output','unused','--plan','afternoon']


def test_afternoon_dry_run_is_zero_network(tmp_path,capsys):
    with patch.object(m,'snapshot',side_effect=AssertionError('network')):
        assert m.main(['--date','2026-10-20','--plan','afternoon','--output',str(tmp_path),
                       '--helper','missing','--profile','missing','--lock','missing'])==0
    result=json.loads(capsys.readouterr().out)
    assert result['end']==datetime.fromisoformat('2026-10-20T15:00:00+08:00').timestamp()
