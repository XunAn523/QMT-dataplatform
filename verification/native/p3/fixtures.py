"""Deterministic boundary, transition and arithmetic corpus (no candidate code)."""
import copy,random,json
from datetime import datetime
from zoneinfo import ZoneInfo
from reference import Oracle
DAY='2026-11-30';SYMBOL='000001.SZ';NS=10**9;M=60*NS
NATIVE='qmt-l1-native-lots-cny.v1';PRECISE='qmt-l1-pvolume-lots-cny.v2'
def t(h,m,s=0):return int(datetime(2026,11,30,h,m,s,tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())*NS
def fact(time=None,seq=2,price='10.123',volume='11',amount='110',**kw):
    return dict(symbol=SYMBOL,event_id='event-'+str(seq),event_time_ns=t(9,30,10) if time is None else time,sequence=seq,generation=1,price=price,cumulative_volume=volume,cumulative_amount=amount,**kw)
def window(**kw):
    v=dict(symbol=SYMBOL,trading_date=DAY,start_ns=t(9,30),end_ns=t(9,31),facts=[fact()],baseline=fact(t(9,29,59),1,volume='10',amount='100'),coverage_complete=True,unit_contract=PRECISE,include_closing_instant=False)
    v.update(kw);return dict(op='minute',window=v)
def auction(observed=True,**kw):
    v=dict(op='auction_config',observed=observed,symbol=SYMBOL,generation=1,trading_date=DAY,start_ns=t(9,15),end_ns=t(9,30),unit_contract=PRECISE,baseline_volume=None,baseline_amount=None,coverage_complete=True);v.update(kw);return v
def zero(time=None,seq=1):
    return dict(symbol=SYMBOL,source_session_id='sdk-1',event_id='zero-'+str(seq),raw_sha256='a'*64,generation=1,sequence=seq,event_time_ns=t(9,15) if time is None else time,received_at_utc_ns=t(9,15),cumulative_volume='0',cumulative_amount='0')
def bar(label,revision=1,**kw):
    v=dict(symbol=SYMBOL,trading_date=DAY,label_ns=label,generation=1,open='10.00',high='11',low='9',close='10.1',volume='0.01',amount='1.001',quality='COMPLETE',committed=True,revision=revision,unit_contract=PRECISE);v.update(kw);return v
def scenarios():
    rng=random.Random(20261201)
    raw=dict(source_id='qmt',source_session_id='sdk-1',source_generation=1,source_sequence=1,feed_sequence=1,feed_kind='l1_tick',symbol=SYMBOL,exchange='SZ',received_at_utc_ns=t(9,31),payload_encoding='qmt-json-lossless',source_sdk_release='test',source_field_schema_revision='v1')
    commands=[]
    for units in [NATIVE,PRECISE,'UNVERIFIED']:
        for counter in ['0','1','99','100','101','1234567890123456789012345','1.01','-1','null','true','"100"','NaN','Infinity','-Infinity']:
            for zero_ in [False,True]:
                body='{"feed_kind":"l1_tick","event_time_ns":'+str(t(9,30))+',"vendor_payload":{"time":'+str(t(9,30)//10**6)+',"lastPrice":'+('0' if zero_ else '10.123456789012345678')+',"amount":'+('0' if zero_ else '12345678901234567890.123456789012345678')+',"volume":'+counter+',"pvolume":'+counter+'}}'
                commands.append(dict(op='project',raw={**raw,'payload':body},unit_contract=units,zero_counters=zero_))
        for body in ['{}','[]','{"feed_kind":"l1_tick","feed_kind":"l1_tick"}','{"feed_kind":"l1_tick","vendor_payload":{}}']:
            commands.append(dict(op='project',raw={**raw,'payload':body},unit_contract=units))
    yield 'lossless_projection',['L1-01','L1-02','L1-05'],commands
    values=['0','-0','0.00','-0E-18','1.000','1E-19','1E31','1E30','9.9999999999999999999999999999','0.123456789012345678','NaN','sNaN','Infinity','-Infinity','1E-999999','1E999999','  +1_000.00 ','bad']
    for _ in range(160):values.append(str(rng.randrange(-10**30,10**30))+'e-'+str(rng.randrange(19)))
    commands=[]
    for a in values:
        commands.append(dict(op='decimal',operation='str',a=a))
        commands.extend(dict(op='decimal',operation='validate',a=a,positive=p) for p in (True,False))
    for _ in range(2000):
        a,b=rng.choice(values),rng.choice(values)
        commands.append(dict(op='decimal',operation=rng.choice(['add','sub','mul','div','cmp']),a=a,b=b,precision=rng.choice([28,128])))
    for a in values:commands.append(dict(op='decimal',operation='scaleb',a=a,b='-2',precision=128))
    yield 'decimal_contexts',['L1-02'],commands
    commands=[]
    for units in [NATIVE,PRECISE,'UNVERIFIED']:
        for value in ['0','-0.000','1.00','1E30','1.000000000000000001','0.100000000000000001','12345678901234567890.123456789012345678',None]:
            for scope in ['OBSERVED_L1_SNAPSHOTS_ONLY','L1_SNAPSHOTS_WITH_CARRY_FORWARD']:
                commands.append(dict(op='public_bar',bar=bar(t(13,1),unit_contract=units,volume=value,amount=value,quality_scope=scope)))
    yield 'public_decimal_serialization',['L1-01','L1-02'],commands
    commands=[window(),window(facts=[]),window(baseline=None),window(coverage_complete=False),window(unit_contract='UNVERIFIED'),window(unit_contract=' unverified\t'),window(unit_contract='\u3000'),window(symbol='\t'+SYMBOL),window(facts=[{**fact(),'event_id':'中'*256}])]
    for k,v in [('price','0'),('price','NaN'),('cumulative_volume','-1'),('cumulative_amount','1e31'),('generation',2),('sequence',0),('event_id','')]:
        f=fact();f[k]=v;commands.append(window(facts=[f]))
    for clock in [t(9,29,59),t(9,30),t(9,30,59),t(9,31)]:commands.append(window(facts=[fact(clock)]))
    f=fact();commands += [window(facts=[f,f]),window(facts=[f,{**f,'price':'12'}]),window(facts=[f,{**f,'event_id':'other'}])]
    for units in [NATIVE,PRECISE]:
        for prices,volumes,amounts in [(['10','12'],['10','10'],['100','100']),(['12','10'],['11','12'],['110','110']),(['10','11'],['9','12'],['99','120'])]:
            for reorder in [False,True]:
                fs=[fact(t(9,30,40 if reorder else 10),2,prices[0],volumes[0],amounts[0]),fact(t(9,30,30),3,prices[1],volumes[1],amounts[1])]
                commands.append(window(facts=fs,unit_contract=units))
    for start,end in [(t(11,29),t(11,30)),(t(14,59),t(15,0)),(t(13,0),t(13,1))]:
        for dt in [-1,0,1,3*NS,3*NS+1]:
            commands.append(window(start_ns=start,end_ns=end,facts=[fact(end+dt)],baseline=fact(start-1,1),include_closing_instant=end==t(15,0),include_midday_tail=end==t(11,30)))
    for _ in range(300):
        count=rng.randrange(1,12);fs=[fact(t(9,30)+rng.randrange(M),i+2,str(rng.randrange(1,100)),str(11+i),str(110+10*i)) for i in range(count)]
        commands.append(window(facts=fs,unit_contract=rng.choice([NATIVE,PRECISE]),coverage_complete=rng.choice([True,False])))
    yield 'minute_boundaries',['L1-02','L1-04','L1-08','L1-12'],commands
    commands=[]
    for base in [None,fact(t(9,30),1),fact(t(9,29,59),1),fact(t(9,31),1),fact(t(11,29),1)]:
        for follow in [None,fact(t(9,32),2),fact(t(9,32),3),fact(t(9,32),2,price='11')]:
            commands.append(dict(op='no_update',symbol=SYMBOL,baseline=base,following=follow,start_ns=t(9,31),end_ns=t(9,32),generation=1))
        commands.append(dict(op='carry',symbol=SYMBOL,baseline=base,start_ns=t(9,31),end_ns=t(9,32),generation=1,unit_contract=PRECISE,revision=3))
    yield 'carry_and_adjacency',['L1-07'],commands
    commands=[]
    for carry in [False,True]:
        for anchor_time in [t(9,20),t(11,28),t(11,29),t(11,30),t(11,30,3)]:
            anchor=fact(anchor_time,10);proof=dict(fact=anchor,source_identity=['sdk-1',1],unit_contract=PRECISE,quality='COMPLETE',quality_scope='L1_SNAPSHOTS_WITH_CARRY_FORWARD' if carry else 'OBSERVED_L1_SNAPSHOTS_ONLY')
            for mode in ['normal','gap','missing','sequence','rollback','unchanged','empty','bridge']:
                first=fact(t(13,0,1),12 if mode in ['sequence','bridge'] else 11,volume='10' if mode=='rollback' else '11' if mode=='unchanged' else '12',amount='110' if mode=='unchanged' else '120')
                commands.append(dict(op='afternoon',symbol=SYMBOL,day=DAY,identity=['sdk-1',1],unit_contract=PRECISE,baseline=anchor,minute=t(13,0)//M,carry=carry,cross_session_verified=False,facts=[] if mode=='empty' else [first],proof=None if mode=='missing' else proof,gap=dict(source_identity=['sdk-1',1],at_ns=t(11,30)) if mode=='gap' else None,zero_bridge=mode=='bridge'))
    yield 'pm_counter_boundary',['L1-08'],commands
    anchor=dict(fact=fact(t(11,29),10,volume='0',amount='0'),source_identity=['sdk-1',1],unit_contract=PRECISE,quality='COMPLETE');saved=None;commands=[];o=Oracle()
    for seq in [11,12,12,14,13]:
        c=dict(op='bridge_observe',saved=saved,proof=zero(t(13,0,seq),seq),anchor=anchor,identity=['sdk-1',1],unit_contract=PRECISE,pm_start=t(13,0));commands.append(c);saved=o.step(c)['result']
    first=fact(t(13,0,30),14);c=dict(op='bridge_freeze',saved=saved,fact=first);commands.append(c);saved=o.step(c)['result']
    for f in [first,{**first,'sequence':15},{**first,'event_id':'changed'}]:commands.append(dict(op='bridge_covers',saved=saved,fact=f,anchor=anchor,identity=['sdk-1',1]))
    yield 'pm_zero_bridge',['L1-08'],commands
    clock=Oracle();clock.step(dict(op='clock_config',source_identity=['sdk-1',1],symbols=[SYMBOL],day=DAY));timeline=clock.step(dict(op='clock_observe',time=t(12,0),symbol=SYMBOL))['state']['clock']
    c=dict(op='lunch_checkpoint',day=DAY,symbol=SYMBOL,source_identity=['sdk-1',1],unit_contract=PRECISE,proof=anchor,last_gap=None,next_cursor=121,expected_cursor=121,last_sequence=10,stopped_at_ns=t(12,0),drained=True,source_timeline=timeline,environment=dict(boot_id='acceptance-boot',pid=100,release='P3-test'))
    commands=[c];value=Oracle().step(c)['result'];r={k:x for k,x in c.items() if k not in ('op','last_sequence','stopped_at_ns','drained','source_timeline')};r.update(op='lunch_recover',value=value,process_started_at_ns=t(14,0),now_ns=t(14,0))
    commands.append(r)
    for changes in [dict(drained=False),dict(last_sequence=11),dict(next_cursor=122),dict(last_gap=dict(source_identity=['sdk-1',1],at_ns=None))]:commands.append({**c,**changes})
    for changes in [dict(value=None),dict(value={**value,'consumed_at_ns':t(12,5)}),dict(environment=dict(boot_id='other',pid=100,release='P3-test')),dict(proof={**anchor,'quality':'PARTIAL'})]:commands.append({**r,**changes})
    yield 'lunch_restart_proof',['L1-08'],commands
    for observed in [False,True]:
        for mode in ['normal','gap','reorder','regress','zero','reference','duplicate','empty','unconfirmed']:
            cs=[auction(observed)]
            if mode=='reference' and observed:cs.append(dict(op='auction_reference',fact=fact(t(9,10),1)))
            if mode in ['zero','reference'] and observed:cs.append(dict(op='auction_zero',proof=zero()))
            if mode!='empty':
                cs += [dict(op='auction_accept',fact=fact(t(9,16),2,volume='0',amount='0')),dict(op='auction_accept',fact=fact(t(9,15,30) if mode=='reorder' else t(9,25),4 if mode=='gap' else 3,volume='1',amount='10'))]
                if mode=='duplicate':cs.append(copy.deepcopy(cs[-1]))
                if mode=='regress':cs.append(dict(op='auction_accept',fact=fact(t(9,26),4,volume='0',amount='0')))
                if mode=='gap':cs.append(dict(op='auction_gap'))
            # Restart from independent oracle checkpoint at every transition.
            o=Oracle();restarted=[]
            for c in cs:
                restarted.append(c);state=o.step(c)['state']
                if 'auction' in state:
                    r=dict(op='auction_restore',checkpoint=state['auction']);restarted.append(r);o.step(r)
            restarted += [dict(op='auction_finish',confirmed=mode!='unconfirmed'),dict(op='auction_finish',confirmed=True)]
            yield f'auction_{observed}_{mode}',['L1-05'],restarted
        o=Oracle();o.step(auction(observed));o.step(dict(op='auction_accept',fact=fact(t(9,16),2,volume='0',amount='0')));state=o.step(dict(op='auction_accept',fact=fact(t(9,25),3,volume='1',amount='10')))['state']['auction']
        commands=[]
        for field,value in [('schema','unknown'),('event_count',-1),('event_count',True),('reasons',['UNKNOWN']),('reasons',['MISSING_BASELINE','MISSING_BASELINE']),('high','Infinity'),('low','0'),('high','1e31'),('last',None),('high','0'*129+'10')]:
            commands.append(dict(op='auction_restore',checkpoint={**state,field:value}))
        commands.append(dict(op='auction_restore',checkpoint={**state,'extra':1}))
        for field in ['first','last','source_open','source_close']:
            for key,value in [('generation',2),('event_time_ns',t(9,31)),('extra',1)]:
                commands.append(dict(op='auction_restore',checkpoint={**state,field:{**state[field],key:value}}))
        if observed:
            for field,value in [('trade_count',-1),('trade_count',3),('traded_high','Infinity'),('traded_low','0'),('traded_high','1'),('traded_low','20'),('explicit_gap',True),('counter_inconsistent',1)]:commands.append(dict(op='auction_restore',checkpoint={**state,field:value}))
            for field in ['traded_open','traded_close']:
                for key,value in [('symbol','other'),('generation',2),('sequence',4),('event_time_ns',t(9,31)),('cumulative_volume','0'),('extra',1)]:commands.append(dict(op='auction_restore',checkpoint={**state,field:{**state[field],key:value}}))
        yield f'corrupt_auction_checkpoint_{observed}',['L1-05'],commands
    c=dict(op='clock_config',source_identity=['sdk-1',1],symbols=[SYMBOL,'600000.SH'],day=DAY)
    commands=[c];o=Oracle();o.step(c)
    for ti in [t(9,10),t(9,15),t(9,30),t(9,29),t(11,30),t(11,30,3),t(11,30,3)+1,t(12,0),t(13,0),t(15,0),t(15,0)+1,t(15,0,3)]:
        c=dict(op='clock_observe',time=ti,symbol=rng.choice(c['symbols']) if 'symbols' in c else rng.choice([SYMBOL,'600000.SH']));commands.append(c);state=o.step(c)['state'];restore=dict(op='clock_restore',checkpoint=state['clock']);commands.append(restore);o.step(restore)
    yield 'source_clock_restore',['L1-03','L1-08','L1-12'],commands
    commands=[]
    for period in [5,15,30,60]:
        for start in [t(9,30),t(13,0)]:
            bs=[bar(start+i*M) for i in range(1,period+1)]
            base=dict(op='rollup',start_ns=start,period_minutes=period,history=bs[:-1],current=bs[-1],include_opening_auction=False);commands.append(base)
            for mode in ['missing','uncommitted','partial','units','generation','revision','auction']:
                v=copy.deepcopy(base)
                if mode=='missing':v['history']=v['history'][1:]
                elif mode=='auction':v['history'].insert(0,bar(start));v['include_opening_auction']=True
                elif mode=='revision':v['history'].append({**v['history'][0],'revision':2,'volume':'0.02'})
                else:v['history'][0][{'uncommitted':'committed','partial':'quality','units':'unit_contract','generation':'generation'}[mode]]={'uncommitted':False,'partial':'PARTIAL','units':NATIVE,'generation':2}[mode]
                commands.append(v)
    yield 'rollup_history',['L1-05','L1-11'],commands
    for mode in ['success','gate_error','send_reject','send_throw','persist_reject','persist_throw','history_error','missing','partial','units']:
        current=bar(t(9,35),committed=False);history=[bar(t(9,30)+i*M) for i in range(5)]
        c=dict(op='emit',current=current,history=history)
        if mode in ['gate_error','send_throw','persist_throw']:c[mode]=True
        elif mode=='send_reject':c['send_success']=False
        elif mode=='persist_reject':c['persist_success']=False
        elif mode=='history_error':c['history_error']='HISTORY_READ_FAILED'
        elif mode=='missing':c['history']=history[1:]
        elif mode=='partial':c['current']={**current,'quality':'PARTIAL','volume':None,'amount':None}
        elif mode=='units':c['current']={**current,'unit_contract':'UNVERIFIED'}
        yield 'publication_'+mode,['L1-09','L1-10','L1-11'],[c,{**c,'current':{**c['current'],'revision':2}}]
