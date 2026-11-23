"""Serial, single-stock wire-contract readiness; never a market-correctness PASS."""
import argparse
import json
from websockets.sync.client import connect

ROUTES=('/ws/quote','/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction')

def validate(route, ack, event):
    if ack.get('event_type')!='control.subscribed' or ack.get('contract_revision')!='split-realtime.v1':
        raise ValueError('split ACK contract')
    if event.get('event_type')=='unavailable':return 'EXPLICIT_UNAVAILABLE'
    if event.get('event_type')!='raw.latest' or event.get('contract_revision')!='split-realtime.v1':
        raise ValueError('raw latest contract')
    expected=dict(zip(ROUTES,('l1_tick','l2_quote','l2_order','l2_transaction')))[route]
    payload=event['payload']
    if payload.get('symbol')!='600900.SH' or payload.get('feed_kind')!=expected or len(payload.get('records',[]))!=1:
        raise ValueError('raw single-record scope')
    if route=='/ws/quote' and (payload.get('selected_source')!='L1' or payload.get('stale') is not None):
        raise ValueError('L1 freshness contract')
    return 'LATEST_RECORD'

def route_port(route,port,l1_port=None,l2_port=None):
    if (l1_port is None)!=(l2_port is None):raise ValueError('both original gateway ports required')
    selected=port if l1_port is None else l1_port if route=='/ws/quote' else l2_port
    if type(selected) is not int or not 1024<=selected<=65535:raise ValueError('bounded original port required')
    return selected


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--host',default='192.168.251.1');parser.add_argument('--port',type=int,default=26001)
    parser.add_argument('--l1-port',type=int);parser.add_argument('--l2-port',type=int)
    args=parser.parse_args();results={}
    for route in ROUTES:
        port=route_port(route,args.port,args.l1_port,args.l2_port)
        with connect(f'ws://{args.host}:{port}{route}?symbols=600900.SH',proxy=None,open_timeout=2,close_timeout=.2,
                     max_size=2*1024**2,max_queue=4,ping_interval=None) as ws:
            results[route]=validate(route,json.loads(ws.recv(timeout=1)),json.loads(ws.recv(timeout=1)))
    print(json.dumps(dict(wire_ready=True,routes=results,market_correctness='UNVERIFIED')))
    return 0

if __name__=='__main__':raise SystemExit(main())
