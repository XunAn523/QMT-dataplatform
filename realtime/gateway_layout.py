"""User-approved intranet gateway ownership; no listener or deployment side effects."""
from ipaddress import ip_address

INTRANET_HOST='192.168.251.1'
PORTS={'l1_raw':26001,'l2_raw':26002,'l1_features':26011,'l2_features':26022}
UNITS={role:'data-platform-public-'+role.replace('_','-')+'.service' for role in PORTS}
L1_RAW_PATH='/ws/poller/l1/quote'
ROUTES={
    'l1_raw':(L1_RAW_PATH,'/ws/quote'),
    'l2_raw':('/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction'),
    'l1_features':('/ws/bars','/api/v1/quote/realtime','/api/v1/quote/realtime/batch',
        '/api/v1/realtime/bars/recover','/api/realtime/bars','/api/v1/realtime/bars/history'),
    'l2_features':('/ws/l2-book','/ws/l2/book'),
}


def route_role(path):
    matches=[role for role,paths in ROUTES.items() if path in paths]
    if len(matches)!=1:raise ValueError('unknown public realtime route')
    return matches[0]


def observer_base_url(profile,path):
    if profile.get('gateway_layout')=='four-public-gateways.v1':
        return 'ws://'+INTRANET_HOST+':'+str(PORTS[route_role(path)])
    return profile['base_url']


def validate_bind(role,host,port):
    if role not in PORTS or host not in (INTRANET_HOST,'127.0.0.1'):
        raise ValueError('explicit approved gateway role and bind address required')
    if type(port) is not int or not 1024<=port<=65535:raise ValueError('bounded listener port required')
    if host==INTRANET_HOST and port!=PORTS[role]:raise ValueError('public gateway port differs from user allocation')
    return host,port


def listener_conflicts(role,listeners):
    """Existing listeners are read-only facts, never authorization to kill them.

    A legacy loopback-only 26011 listener can coexist with a new intranet-only
    26011 listener. A wildcard listener conflicts conservatively, including IPv6.
    """
    if role not in PORTS:raise ValueError('unknown gateway role')
    matches=[]
    for item in listeners:
        if item['port']!=PORTS[role]:continue
        host=item['host']
        try:conflict=host==INTRANET_HOST or host=='*' or ip_address(host).is_unspecified
        except ValueError:raise ValueError('unverified listener address') from None
        if conflict:matches.append(dict(item))
    return matches
