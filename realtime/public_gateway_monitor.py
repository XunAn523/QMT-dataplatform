"""Read-only four-role deployment evidence; market correctness is separate."""
import json
from pathlib import Path
import re
import urllib.request
from realtime.gateway_layout import INTRANET_HOST,PORTS,UNITS

MARKER=Path('/etc/data-platform/realtime/public-gateway-releases.json')


def validate_marker(marker):
    if (marker.get('schema')!='four-public-gateways.v1' or marker.get('host')!=INTRANET_HOST
            or marker.get('ports')!=PORTS or set(marker.get('components',{}))!=set(UNITS.values())
            or any(not re.fullmatch('[0-9a-f]{40}',x) for x in marker['components'].values())):
        raise ValueError('exact four public gateway registration required')
    return marker


def read_health(role):
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,*a,**k):return None
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    with opener.open('http://'+INTRANET_HOST+':'+str(PORTS[role])+'/health',timeout=1) as r:
        body=r.read(65537)
        if len(body)>65536:raise ValueError('health budget exceeded')
        return json.loads(body)


def collect(marker,*,state_reader=None,health_reader=read_health,phase='UNKNOWN'):
    from scripts.verify.acceptance_snapshot import process_state
    validate_marker(marker);reader=state_reader or process_state
    states={};health={};checks={};errors={}
    for role,unit in UNITS.items():
        try:
            state=reader(unit);sample=health_reader(role);states[unit]=state;health[role]=sample
            releases=set(re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?=/|:|$)',state.get('pythonpath') or ''))
            release=marker['components'][unit]
            expected='ORIGINAL_'+role[:2].upper()+'_ONLY' if role.endswith('_raw') else role
            checks[role+'_identity']=(state.get('ActiveState')=='active' and int(state['MainPID'])>0
                and releases=={release} and sample.get('pid')==int(state['MainPID'])
                and sample.get('release')==release and sample.get('role')==expected)
            checks[role+'_ready']=(sample.get('ready') is True or
                (role.endswith('_features') and phase in ('POSTCLOSE','NONTRADING','PREOPEN','LUNCH')))
            checks[role+'_bounded']=(type(sample.get('max_connections')) is int
                and 1<=sample['max_connections']<=50 and 0<=sample.get('connections',-1)<=sample['max_connections']
                and 0<=sample.get('pool_bytes',-1)<=64*1024**2)
        except Exception as error:
            errors[role]=type(error).__name__;checks[role+'_identity']=False
    pids=[s.get('MainPID') for s in states.values()]
    checks['four_distinct_processes']=len(pids)==4 and len(set(pids))==4 and '0' not in pids
    checks['original_connection_budget']=sum(health.get(r,{}).get('max_connections',51) for r in ('l1_raw','l2_raw'))<=50
    checks['function_connection_budget']=sum(health.get(r,{}).get('max_connections',51) for r in ('l1_features','l2_features'))<=50
    checks['total_connection_budget']=sum(health.get(r,{}).get('max_connections',51) for r in PORTS)<=50
    return dict(states=states,health=health,checks=checks,errors=errors,phase=phase,market_correctness='UNVERIFIED')
