"""Fixed boundary scenarios and reproducible synthetic histories, never market proof."""
from dataclasses import replace
import hashlib
import json
import math
import random
import copy
from reference import *
from realtime.tests.streaming.test_l2_book import _raw
from realtime.tests.runtime.test_l2_book_policy import verified_document
from realtime.tests.runtime.test_l2_quantity_contract import document as v2_document

SYMBOL = '600900.SH'
DAY = '2026-11-10'


def profile(name, symbols=(SYMBOL,)):
    if name == 'unverified':
        return L2BookPolicy.unverified(symbols)
    d = verified_document() if name.startswith('v1') else v2_document()
    d['symbols'] = list(symbols)
    if name.startswith('v1'):
        d['price_ticks'] = dict.fromkeys(symbols, '0.01')
        if name == 'v1_mismatch':
            d['quantity_units']['l2_quote'] = 'LOT_100_SHARES'
    if name in ('v2_proof', 'v2_working_grid'):
        d.update(evidence_origin='SYNTHETIC_GOLDEN', semantics_verified=True, snapshot_verified=True,
                 price_ticks=dict.fromkeys(symbols, '0.01'))
        d['evidence_sha256'].update(semantics='c'*64, prices='d'*64)
    p = L2BookPolicy.from_document(d, symbols, allow_synthetic=True)
    if name in ('v2_working', 'v2_working_grid'):
        p = replace(p, execution_mode='USER_APPROVED_WORKING_V1', execution_contract_sha256='a'*64)
    return p


def quote(t, qty=100, price=10, asks=None, bids=None):
    return L2BookEvent(t, 'quote', bids=tuple(bids) if bids is not None else (PriceLevel(price, qty),),
                       asks=tuple(asks) if asks is not None else (PriceLevel(11, 100),))


def order(t, key='B', qty=20, side=1, price=10, order_type=1):
    return L2BookEvent(t, 'order', order_id=key, direction=side, order_type=order_type, price=price, quantity=qty)


def trade(t, qty=5, buy='B', sell=None, flag=2, price=10):
    return L2BookEvent(t, 'transaction', buy_order_id=buy, sell_order_id=sell, trade_flag=flag, trade_type=0, price=price, quantity=qty)


class Scene:
    def __init__(self, name, rules, p='v1_proof', mode='fitter', limits=None, quality='EVIDENCE_V1', symbols=(SYMBOL,), accept_all=False):
        self.name, self.rules = name, rules
        self.policy = p if isinstance(p,L2BookPolicy) else profile(p, symbols)
        self.config = dict(op='configure', schema='qmt.l2-replay.v1', allow_live=False, mode=mode,
                           policy=policy_wire(self.policy), limits=dict(max_depth=10, max_orders=100000, max_generations_per_symbol=1) | (limits or {}),
                           quality_scope=quality, day=DAY, day_start_ns=timestamp(DAY, 0), book_epoch='p2-frozen-epoch', accept_all=accept_all)
        self.steps = [self.config]
        self.sequence = 0
        self.feeds = {}

    def take(self, event, *, seq=None, fs=None, symbol=SYMBOL, generation=1, session='session', revision=None, payload=None, now=None, raw_override=None):
        f = FeedKind('l2_'+event.kind)
        key = symbol, f
        self.sequence = self.sequence+1 if seq is None else seq
        self.feeds[key] = self.feeds.get(key, 0)+1 if fs is None else fs
        raw = replace(_raw(self.sequence, self.feeds[key], f, event), symbol=symbol,
                      exchange='SSE' if symbol.endswith('SH') else 'SZSE', source_generation=generation,
                      source_session_id=session, received_at_utc_ns=1000000+self.sequence)
        if revision is not None:
            raw = replace(raw, source_field_schema_revision=revision)
        if payload is not None:
            raw = replace(raw, raw_payload=payload)
        if raw_override:
            raw = raw_override(raw)
        wire, mapping = raw_wire(raw)
        self.steps.append(dict(op='ingest' if self.config['mode']=='lane' else 'apply', input=wire, mapping=mapping,
                               now=now if now is not None else 2000000+self.sequence))
        return self

    def action(self, op, **kw):
        self.steps.append(dict(op=op, **kw)); return self


def scenarios(fuzz_seeds=8, fuzz_steps=200):
    out = []
    def add(name, rules, **kw):
        s=Scene(name, rules, **kw);out.append(s);return s
    for p in ['unverified','v1_proof','v1_mismatch','v2_units','v2_proof','v2_working','v2_working_grid']:
        add('profile_'+p,['L2-03','L2-04','L2-05','L2-06'],p=p).take(quote(100)).take(order(300)).take(quote(200,80)).take(order(400,qty=5,side=3))
    for p in ['v1_proof','v2_proof','v2_working']:
        add('warmup_'+p,['L2-05','L2-12'],p=p).take(order(100)).take(quote(200,bids=[],asks=[])).take(order(300))
        add('equal_cut_'+p,['L2-05','L2-06'],p=p).take(quote(100)).take(order(100)).take(order(200,key='C')).take(quote(200,120))
        add('same_time_replay_'+p,['L2-06','L2-07'],p=p).take(quote(100)).take(order(300)).take(trade(300)).take(quote(200,80))
    add('identity_conflict',['L2-01']).take(quote(100)).take(order(200),revision='other').take(quote(300))
    add('session_conflict',['L2-01']).take(quote(100)).take(order(200),session='other').take(quote(300))
    add('source_duplicate',['L2-01']).take(quote(100)).take(order(200),seq=1).take(order(300),fs=1)
    add('feed_gap_and_time_regression',['L2-01','L2-07']).take(quote(300)).take(order(400),fs=3).take(order(500),fs=6).take(quote(200)).take(quote(600))
    add('generation_eviction',['L2-01','L2-13']).take(quote(100)).take(order(200)).take(quote(300),generation=2,session='new',seq=1,fs=1).take(quote(400),generation=1,seq=3,fs=2)
    add('seed_public_sequence',['L2-12'],p='v2_working').action('seed',symbol=SYMBOL,session='session',generation=1,sequence=42).take(quote(100)).take(order(200)).action('seed',symbol=SYMBOL,session='wrong',generation=1,sequence=41)
    add('unicode_session_floor',['L2-01','L2-12'],p='v2_working').action('seed',symbol=SYMBOL,session='会'*256,generation=1,sequence=42).take(quote(100),session='会'*256).action('seed',symbol=SYMBOL,session='会'*257,generation=2,sequence=43)
    s=add('uint64_identity_and_feed_sum',['L2-01','L2-03','L2-12'])
    for i,event in enumerate([quote(100),order(200)]):
        s.take(event,generation=2**64-1,seq=2**63+5+i,fs=2**63+1+i,now=2000000+i,
               raw_override=lambda raw:replace(raw,received_at_utc_ns=1000000))
    for cut in (299,300,301):
        add('history_floor_'+str(cut),['L2-06','L2-07'],limits={'max_recent_events':1}).take(quote(100)).take(order(300)).take(order(400,key='C')).take(quote(cut,80))
    from realtime.split_runtime.safe_l2_fitter import _OrderState
    encoded=replace(order(200),price=1000)
    size=len(repr((encoded,{'B':None})).encode())+64
    for budget in (1,size-1,size,size+1):
        add('byte_budget_'+str(budget),['L2-07'],limits={'max_recent_bytes':budget}).take(quote(100)).take(order(200)).take(quote(150,80))
    for advance in (100,101):
        add('window_'+str(advance),['L2-07'],limits={'recent_window_ns':100}).take(quote(100)).take(order(200)).take(order(200+advance,key='C')).take(quote(199,80))
    add('references_and_atomic_underflow',['L2-08','L2-09','L2-10']).take(quote(100)).take(order(200)).take(order(210,key='S',side=2,price=11,qty=10)).take(trade(220,qty=11,sell='S')).take(trade(230,qty=5,sell='S')).take(trade(240,buy='missing',sell='S')).take(order(250,qty=99,side=3))
    add('reference_failures',['L2-08','L2-09','L2-10']).take(quote(100)).take(order(200)).take(order(210)).take(order(220,side=4)).take(order(230,key='missing',side=3)).take(trade(240,buy='B',sell='B')).take(trade(250,buy=None,sell='B')).take(trade(260,buy='missing',flag=3,price=0)).take(trade(270,buy='B',sell='B',flag=3,price=0)).take(trade(280,flag=3,price=0))
    add('order_capacity',['L2-08'],limits={'max_orders':1}).take(quote(100)).take(order(200)).take(order(300,key='C')).take(order(400,side=3,qty=20)).take(order(500,key='C'))
    add('zero_market_order',['L2-08'],p='v2_working').take(quote(100)).take(order(200,price=0,order_type=4)).take(order(300,price=0,order_type=6))
    add('quote_reconciliation',['L2-06','L2-09']).take(quote(100)).take(order(200,qty=80)).take(order(210,key='C',qty=80)).take(quote(220,100)).take(order(230,side=3,qty=5))
    add('float_reference_reconciliation',['L2-03','L2-06','L2-09']).take(quote(100,qty=1e16)).take(order(200,qty=1e16)).take(order(210,key='C',qty=1.0)).take(order(220,key='D',qty=1.0)).take(order(400,qty=1e16,side=3)).take(quote(300,qty=1e16+2)).take(trade(500,buy='C',qty=1.0))
    add('zero_quote_quantity',['L2-03','L2-08']).take(quote(100,qty=0)).take(order(200)).take(quote(300,qty=0)).take(trade(400))
    add('gap_reference_invalidation',['L2-10','L2-12']).take(quote(100)).take(order(200)).action('invalidate',symbols=[SYMBOL],reason='TEST_GAP').take(trade(300)).take(quote(400,80))
    for reason in ['live_transport_gap','shared_source_loss']:
        s=add('raw_gap_'+reason,['L2-01','L2-10','L2-12']).take(quote(100)).take(order(200))
        raw=copy.deepcopy(s.steps[-1]['input'])
        # A feed-scoped L1 loss must leave L2 alone for known independent-loss
        # reasons; an unknown shared-source loss must invalidate its references.
        raw.update(feed_kind='l1_tick',event=None)
        raw['oracle_raw'].update(feed_kind='l1_tick',l2_book_event=None)
        s.action('gap',input=raw,end=5,reason=reason).action('gap',input=raw,end=5,reason=reason).take(trade(300),seq=6).take(quote(400),seq=7)
    s=add('raw_gap_all_symbols',['L2-01','L2-10'],symbols=(SYMBOL,'000001.SZ')).take(quote(100)).take(quote(100),symbol='000001.SZ')
    s.action('gap',input=copy.deepcopy(s.steps[-1]['input']),end=10,reason='TEST_GAP',all_symbols=True).take(order(200),seq=11)
    for quality in ['EVIDENCE_V1','GENERATION_ONLY_V1']:
        add('quality_'+quality,['L2-11','L2-12'],quality=quality).take(quote(timestamp(DAY,10),price=12)).take(order(timestamp(DAY,10)+1,key='unknown',side=3)).take(quote(timestamp(DAY,10)+2))
        add('no_proof_quality_'+quality,['L2-11'],quality=quality,p='unverified').take(quote(100)).take(order(200))
    for qty in [0.29,0.001,True,float('inf'),float('nan'),2**53]:
        add('quantity_'+repr(qty),['L2-03'],p='v2_units').take(quote(100)).take(quote(200,qty))
    for qty in [0.5,2**53-1,2**53]:
        add('delta_quantity_'+str(qty),['L2-03','L2-08'],p='v2_working').take(quote(100,0)).take(order(200,qty=qty)).take(order(300,key='C',qty=1))
    for n in [0,1,4,5]:
        price=10.0
        for _ in range(n):price=math.nextafter(price,math.inf)
        add('price_ulp_'+str(n),['L2-04']).take(quote(100)).take(order(200,price=price))
    for price in [10.005,1e13,1e100,True,float('nan'),float('inf')]:
        add('price_'+repr(price),['L2-04']).take(quote(100)).take(quote(200,price=price))
    add('duplicate_quote_price',['L2-04','L2-12']).take(quote(100)).take(quote(200,bids=[PriceLevel(10,100),PriceLevel(math.nextafter(10,math.inf),20)]))
    for key in ['90071992547409931234567890',"both'\"\\",'订单\t\x00\u200b😀']:
        add('id_'+hashlib.sha256(key.encode()).hexdigest()[:8],['L2-03','L2-07','L2-08']).take(quote(100)).take(order(300,key=key,qty=20.5)).take(quote(200,80)).take(order(400,key=key,qty=5.25,side=3))
    for count in [10,64,4096,4097]:
        rows=[PriceLevel(100+i*.01,100) for i in range(count)]
        add('depth_'+str(count),['L2-08','L2-12']).take(quote(100,bids=rows,asks=[])).take(order(200,price=99))
    add('live_only_restart',['L2-13'],mode='lane',accept_all=True,quality='GENERATION_ONLY_V1').take(quote(timestamp(DAY,10))).action('restart').action('recover',stored_book={'bids':[{'price':10,'quantity':100}]}).take(order(timestamp(DAY,10)+1)).take(quote(timestamp(DAY,10)+2)).action('clear').take(quote(timestamp(DAY,10)+3))
    s=add('source_time_boundaries',['L2-02'],mode='lane',quality='GENERATION_ONLY_V1')
    moments=[timestamp(DAY,9,29,59)+999999999,timestamp(DAY,9,30),timestamp(DAY,11,30),timestamp(DAY,11,30)+1,timestamp(DAY,12),timestamp(DAY,13),timestamp(DAY,14,57)-1,timestamp(DAY,14,57),timestamp(DAY,15),timestamp(DAY,15,0,3),timestamp(DAY,10)]
    for at in moments:s.take(quote(at),now=timestamp(DAY,8))
    s=add('wrong_day_and_host_skew',['L2-02'],mode='lane')
    s.take(quote(timestamp(DAY,10)),now=timestamp(DAY,8)).take(quote(timestamp('2026-11-11',10))).take(quote(timestamp(DAY,10)+1),now=timestamp(DAY,16))
    s=add('lane_identity_and_epoch',['L2-01','L2-12'],mode='lane',quality='GENERATION_ONLY_V1')
    s.take(quote(timestamp(DAY,10))).take(quote(timestamp(DAY,10)),fs=1).take(quote(timestamp(DAY,10)),fs=1,payload=b'conflict')
    s.take(order(timestamp(DAY,10)+1),generation=2,session='new',seq=1,fs=1).take(quote(timestamp(DAY,10)+2),generation=2,session='new',fs=1).take(quote(timestamp(DAY,10)+3),generation=1,fs=2)
    s=add('raw_normalizer_boundary',['L2-01','L2-03'],mode='lane')
    s.take(quote(timestamp(DAY,10)))
    payload=json.dumps(dict(event_time_ns=timestamp(DAY,10)+1,vendor_payload=dict(entrustNo=90071992547409931234567890,entrustDirection=1,entrustType=1,price=10,volume=20))).encode()
    s.take(order(timestamp(DAY,10)+1),raw_override=lambda raw:replace(raw,l2_book_event=None,raw_payload=payload))
    s.take(order(timestamp(DAY,10)+2),raw_override=lambda raw:replace(raw,l2_book_event=None,raw_payload=b'{"bad":NaN}'))
    symbols=tuple(f'{600900+i:06}.SH' for i in range(16))
    s=add('multi_symbol_hotspot',['L2-01','L2-08','L2-12'],symbols=symbols,limits={'max_symbols':16})
    for symbol in symbols:s.take(quote(100),symbol=symbol)
    for n in range(100):s.take(order(200+n,key=str(n),qty=n+1),symbol=SYMBOL)
    # Exercise all thirteen rule families for each declared capability profile.
    # Shared clocks/identity/lifecycle rules still run instead of being inferred
    # from a different profile's pass.
    shared={'identity_conflict','source_time_boundaries','uint64_identity_and_feed_sum','equal_cut_v1_proof',
            'same_time_replay_v1_proof','history_floor_299','references_and_atomic_underflow','reference_failures',
            'order_capacity','zero_market_order','quote_reconciliation','gap_reference_invalidation',
            'quality_EVIDENCE_V1','quality_GENERATION_ONLY_V1','live_only_restart','depth_64'}
    templates=[s for s in out if s.name in shared]
    for p in ['unverified','v1_proof','v1_mismatch','v2_units','v2_proof','v2_working','v2_working_grid']:
        for original in templates:
            s=object.__new__(Scene);s.name='cross_'+p+'_'+original.name;s.rules=list(original.rules)
            s.policy=profile(p,original.policy.symbols);s.config=copy.deepcopy(original.config)
            s.config['policy']=policy_wire(s.policy);s.steps=[s.config]+copy.deepcopy(original.steps[1:]);out.append(s)
    for seed in range(fuzz_seeds):
        rng=random.Random(seed);p=['v1_proof','v2_working','v2_proof','unverified'][seed%4]
        s=add(f'fixed_history_{seed:02}',[f'L2-{i:02}' for i in (3,4,5,6,7,8,9,10,11,12)],p=p,limits={'max_recent_events':19,'max_recent_bytes':6000})
        s.take(quote(100));last=100
        for _ in range(fuzz_steps):
            last+=rng.randrange(1,10);choice=rng.randrange(10);key='B'+str(rng.randrange(12))
            if choice<2:s.take(quote(max(101,last-rng.randrange(30)),qty=rng.randrange(80,160)))
            elif choice<7:s.take(order(last,key=key,qty=rng.randrange(1,25),side=rng.choice([1,1,2,3,4]),price=rng.choice([10,10.01,11])))
            else:s.take(trade(last,qty=rng.randrange(1,30),buy=key,sell='B'+str(rng.randrange(12)) if choice==9 else None))
    return out
