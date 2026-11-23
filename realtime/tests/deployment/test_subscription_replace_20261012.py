from datetime import datetime, timezone, timedelta
import json
from pathlib import Path

import pytest

from deploy.realtime.linux import replace_subscriptions_20261012 as tool
from realtime.poller_owner.replay_callback_adapter import validate_subscription_parity_manifest


def baseline():
    return json.loads((Path(__file__).parents[1]/'fixtures/replay/sealed/subscription_parity_manifest.json').read_text())


def test_exact_watchlist_and_unchanged_contract():
    old=baseline(); new=json.loads(tool.make_manifest(old))
    assert not validate_subscription_parity_manifest(new)
    assert old==baseline()
    assert len(tool.L1)==11 and len(set(tool.L1))==11
    assert len(tool.L2)==7 and all(not s.endswith('.BJ') for s in tool.L2)
    assert tuple(s for s in tool.L1 if s.endswith('.BJ'))==('920189.BJ','920029.BJ','920181.BJ','920161.BJ')
    assert set(tool.L2)=={'601318.SH','600900.SH','603601.SH','300342.SZ','688126.SH','688449.SH','688981.SH'}
    assert sum(len(s['symbols']) for s in new['subscriptions'])==32
    assert sum(len(s['symbols']) for s in new['subscriptions'] if s['lane']!='l1tick')+1==22
    for prior,item in zip(old['subscriptions'],new['subscriptions']):
        assert item['symbols']==list(tool.L1 if item['lane']=='l1tick' else tool.L2)
        assert item['markets']==(['BJ','SH','SZ'] if item['lane']=='l1tick' else ['SH','SZ'])
        for key in ('lane','period','options','subscription_id'): assert item[key]==prior[key]


def test_reject_bad_manifest():
    old=baseline(); old['subscriptions'][0]['symbols']=['000001.SZ']
    with pytest.raises(ValueError): tool.make_manifest(old)


def config(monkeypatch):
    b=json.dumps(baseline()).encode(); sha=tool.digest(b)
    monkeypatch.setattr(tool,'OLD_HASH',sha)
    return {n:b if n==tool.FILES[0] else ('prefix '+sha+' suffix\n').encode() for n in tool.FILES}


def test_all_bound_hashes_replaced_exactly(monkeypatch):
    saved=config(monkeypatch); new,sha=tool.prepare(saved)
    assert sha==tool.digest(new[tool.FILES[0]])
    for name in tool.FILES[1:]:
        assert new[name]==saved[name].replace(tool.OLD_HASH.encode(),sha.encode())


@pytest.mark.parametrize('name',tool.FILES)
def test_any_baseline_drift_rejected(monkeypatch,name):
    saved=config(monkeypatch); saved[name]=b'changed'
    with pytest.raises(ValueError): tool.prepare(saved)


def test_duplicate_hash_rejected(monkeypatch):
    saved=config(monkeypatch); saved['qmt.env']+=tool.OLD_HASH.encode()
    with pytest.raises(ValueError): tool.prepare(saved)


@pytest.mark.parametrize('action',['restart','reload','reset-failed','datacenter'])
def test_forbidden_service_actions(action):
    with pytest.raises(ValueError): tool.source_command(action)


@pytest.mark.parametrize('action',['start','stop'])
def test_only_exact_source_touched(monkeypatch,action):
    calls=[]; monkeypatch.setattr(tool,'run',lambda *a,**kw:calls.append(a))
    tool.source_command(action)
    assert calls==[('systemctl',action,tool.SOURCE,* (('--no-block',) if action=='start' else ()))]


@pytest.mark.parametrize('failure',['apply','start','verify'])
def test_partial_failure_rolls_back_once(failure):
    calls=[]; failed=False
    def action(name):
        def call(*args):
            nonlocal failed
            key='rollback_verify' if args and args[0] else name
            calls.append(key)
            if key==failure and not failed:
                failed=True; raise RuntimeError('injected')
        return call
    with pytest.raises(RuntimeError):
        tool.transaction(*(action(x) for x in ('stop','apply','start','verify','restore')))
    assert calls[-4:]==['stop','restore','start','rollback_verify']
    assert calls.count('restore')==1


def test_transaction_success():
    calls=[]
    tool.transaction(lambda:calls.append('stop'),lambda:calls.append('apply'),
                     lambda:calls.append('start'),lambda rollback:calls.append(rollback),
                     lambda:calls.append('restore'))
    assert calls==['stop','apply','start',False]


@pytest.mark.parametrize('date,hour,allowed',[('2026-10-12',14,False),('2026-10-12',15,True),
                                           ('2026-10-12',18,False),('2026-10-13',16,False)])
def test_postclose_window(date,hour,allowed):
    now=datetime.fromisoformat(date).replace(hour=hour,tzinfo=timezone(timedelta(hours=8)))
    if allowed: tool.window(now)
    else:
        with pytest.raises(RuntimeError): tool.window(now)


def test_source_metric_requires_single_series():
    row='data_platform_realtime_active_subscription_count{role="qmt-source",replica="owner"} 32\n'
    assert tool.metric_value(row,'active_subscription_count')==32
    for value in ('',row+row):
        with pytest.raises(RuntimeError): tool.metric_value(value,'active_subscription_count')


def test_owner_probe_uses_existing_database_capable_venv(monkeypatch):
    calls=[]; monkeypatch.setattr(tool,'run',lambda *a,**kw:calls.append(a))
    tool.owner_check('active')
    assert calls[0][:3]==('/opt/data-platform/venv-realtime-qmt/bin/python','-m','scripts.verify.verify_qmt_owner_guard')
    assert calls[0][-1]=='--expect-active'
