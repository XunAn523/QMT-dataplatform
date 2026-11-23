"""Small refusal evidence; never increases a quota or changes authentication."""
import json
import time
import urllib.parse
import urllib.request


def http_status(error):
    status=getattr(getattr(error,'response',None),'status_code',None)
    return status if type(status) is int and 100<=status<=599 else None


def read_health(base):
    url=urllib.parse.urlsplit(base)
    if url.scheme not in ('ws','wss') or url.username or url.password or url.query or url.fragment:
        raise ValueError('plain observer gateway origin required')
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,*args,**kwargs):return None
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    with opener.open(urllib.parse.urlunsplit(('https' if url.scheme=='wss' else 'http',url.netloc,'/health','','')),
                     timeout=1) as response:
        body=response.read(65537)
    if len(body)>65536:raise ValueError('probe health budget')
    value=json.loads(body)
    if not isinstance(value,dict):raise ValueError('probe health object')
    return value


def refusal_context(error,profile,route,*,health_reader=None):
    status=http_status(error)
    value=dict(http_status=status,classification='HTTP_REFUSAL' if status else 'TRANSPORT_OR_ACK_FAILURE',
        observed_at_utc_ns=time.time_ns(),cause_confirmed=False)
    if status!=403:return value
    from realtime.gateway_layout import observer_base_url
    try:
        health=(health_reader or read_health)(observer_base_url(profile,route))
        # No credentials, response headers, arbitrary body or user data retained.
        counts={key:health.get(key) for key in ('pid','connections','max_connections','ready')}
        for key in ('pid','connections','max_connections'):
            if type(counts[key]) is not int or counts[key]<0:raise ValueError('invalid health count')
        if type(counts['ready']) is not bool or counts['max_connections']<=0:raise ValueError('invalid health contract')
        value.update(health=counts,health_observed_at_utc_ns=time.time_ns(),
            classification='HTTP_403_CAPACITY_OBSERVED' if counts['connections']>=counts['max_connections'] else 'HTTP_403_UNEXPLAINED',
            capacity_scope='adjacent_active_count; pending_or_close_cleanup_races_not_proven')
    except Exception as error:
        value.update(classification='HTTP_403_HEALTH_UNAVAILABLE',health_error_type=type(error).__name__)
    return value
