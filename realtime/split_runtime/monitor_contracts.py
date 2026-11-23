"""Three-state current-owner evidence; no legacy replica or quantile borrowing."""
from realtime.split_runtime.protocol import timestamp,day_of


def sample_source_time_ns(sample):
    """No wall-clock fallback for market-phase/latency-window classification."""
    if not isinstance(sample,dict) or sample.get('source_day_bound') is False:return None
    timeline=sample.get('source_timeline') or sample.get('bar_worker',{}).get('source_timeline')
    if not isinstance(timeline,dict):return None
    value=timeline.get('max_source_time_ns')
    if (timeline.get('policy_revision') not in ('l1-source-time-only.v1','l2-source-time-only.v1')
            or type(value) is not int or value<=0):return None
    try:return value if day_of(value)==timeline.get('day') else None
    except (ValueError,OverflowError,OSError):return None


def market_phase(now_ns,calendar):
    if calendar is None:return 'UNKNOWN'
    day=day_of(now_ns)
    try:
        if calendar.bucket(event_time_ns=timestamp(day,9,31),period_seconds=60) is None:return 'NONTRADING'
    except (ValueError,TypeError,KeyError):return 'UNKNOWN'
    if now_ns<timestamp(day,9,15):return 'PREOPEN'
    if now_ns<timestamp(day,9,30):return 'AUCTION'
    if now_ns<=timestamp(day,11,30,3) or timestamp(day,13)<=now_ns<=timestamp(day,15,0,3):return 'MARKET'
    if now_ns<timestamp(day,13):return 'LUNCH'
    return 'POSTCLOSE'


def current_latency(current,previous,*,phase):
    def result(status='UNVERIFIED',reason='missing_metrics',**kw):return dict(status=status,reason=reason,**kw)
    out={name:result() for name in ('worker','callback','p99')}
    if phase!='MARKET':return {name:result(reason='outside_continuous_window') for name in out}
    if not previous:return {name:result(reason='no_previous_window') for name in out}
    if any(current.get(k)!=previous.get(k) for k in ('pid','release')):
        return {name:result(reason='process_or_release_changed') for name in out}
    if 'input_population' in current or 'input_population' in previous:
        return _population_latency(current.get('input_population'),previous.get('input_population'))
    names=('fitted','worker_ge_1ms','callback_ge_1ms','callback_missing')
    a=current.get('stats',{});b=previous.get('stats',{})
    if any(type(v.get(k)) is not int or v[k]<0 for v in (a,b) for k in names):return out
    delta={k:a[k]-b[k] for k in names}
    if any(v<0 for v in delta.values()):return {name:result(reason='counter_reset') for name in out}
    count=delta['fitted']
    for name,key in (('worker','worker_ge_1ms'),('callback','callback_ge_1ms')):
        bad=delta[key]
        if bad>count:out[name]=result(reason='invalid_counters')
        elif name=='callback' and delta['callback_missing']:out[name]=result('FAIL','missing_callback',new_samples=count)
        elif bad:out[name]=result('FAIL','event_at_or_above_1ms',new_samples=count,ge_1ms=bad)
        elif count<100:out[name]=result(reason='insufficient_new_samples',new_samples=count)
        else:out[name]=result('PASS','all_new_events_lt_1ms',new_samples=count,ge_1ms=0)
    h=current.get('worker_histogram',{});old=previous.get('worker_histogram',{})
    buckets=h.get('buckets');prior=old.get('buckets')
    if (isinstance(buckets,list) and isinstance(prior,list) and len(buckets)==len(prior)==7
            and all(type(x) is int and x>=0 for x in buckets+prior)):
        d=[x-y for x,y in zip(buckets,prior)]
        if count>=100 and min(d)>=0 and sum(d)==count:
            rank=(99*count+99)//100;total=0
            for i,n in enumerate(d):
                total+=n
                if total>=rank:
                    upper=(50_000,100_000,250_000,500_000,1_000_000,5_000_000,None)[i]
                    out['p99']=result('PASS' if upper is not None and upper<=1_000_000 else 'FAIL',
                        'window_histogram_bucket',upper_exclusive_ns=upper,new_samples=count,
                        quantile_scope='window_bucket_bound_not_exact_p99')
                    break
    return out


def _population_latency(current,previous):
    def unknown(reason):return {name:dict(status='UNVERIFIED',reason=reason) for name in ('worker','callback','p99')}
    if not isinstance(current,dict) or not isinstance(previous,dict):return unknown('population_schema_changed')
    if any(value.get('consistent') is not True or value.get('complete_timing') is not True for value in (current,previous)):
        return unknown('population_or_timing_incomplete')
    try:
        for value in (current,previous):
            counters=[value['admitted_total'],value['callback_missing_total']]
            for name in ('admitted_histogram','callback_histogram'):
                counters.extend((value[name]['count'],value[name]['ge_1ms']))
                counters.extend(value[name]['buckets'])
            if any(type(n) is not int or n<0 for n in counters):return unknown('population_metrics_invalid')
        count=current['admitted_total']-previous['admitted_total']
        if type(count) is not int or count<0:return unknown('population_reset')
        out={}
        for name,key in (('worker','admitted_histogram'),('callback','callback_histogram')):
            a,b=current[key],previous[key]
            d=a['count']-b['count'];bad=a['ge_1ms']-b['ge_1ms']
            if min(d,bad)<0 or bad>d or d>count:return unknown('population_histogram_invalid')
            missing=current.get('callback_missing_total',0)-previous.get('callback_missing_total',0) if name=='callback' else 0
            if d+missing!=count or missing<0:return unknown('population_histogram_not_conserved')
            out[name]=dict(status='FAIL' if bad or missing else 'PASS' if count>=100 else 'UNVERIFIED',
                reason='missing_callback' if missing else 'event_at_or_above_1ms' if bad else
                       'all_admitted_events_lt_1ms' if count>=100 else 'insufficient_new_samples',
                new_samples=count,ge_1ms=bad,missing=missing,scope='all_admitted_including_no_output_and_errors')
        a,b=current['admitted_histogram']['buckets'],previous['admitted_histogram']['buckets']
        if len(a)!=7 or len(b)!=7:return unknown('population_buckets_invalid')
        d=[x-y for x,y in zip(a,b)]
        if min(d)<0 or sum(d)!=count:return unknown('population_buckets_not_conserved')
        out['p99']=dict(status='UNVERIFIED',reason='insufficient_new_samples',new_samples=count)
        if count>=100:
            rank=(99*count+99)//100;total=0
            for index,n in enumerate(d):
                total+=n
                if total>=rank:
                    upper=(50000,100000,250000,500000,1000000,5000000,None)[index]
                    out['p99']=dict(status='PASS' if upper is not None and upper<=1000000 else 'FAIL',
                        reason='window_histogram_bucket',upper_exclusive_ns=upper,new_samples=count,
                        quantile_scope='window_bucket_bound_not_exact_p99',scope='all_admitted')
                    break
        return out
    except (KeyError,TypeError,ValueError):return unknown('population_metrics_invalid')


def current_gateway_latency(current,previous,*,phase):
    from realtime.split_runtime.precise_attribution import precise_gateway_window
    result=dict(status='UNVERIFIED',reason='missing_gateway_evidence',
        measurement='local_zmq_recv_return_before_envelope_decode_to_gateway_ws_call_before_await',
        scope='streaming_versions_initial_cache_separate',
        precise_attribution=precise_gateway_window(current,previous,phase=phase))
    if phase!='MARKET':return dict(result,reason='outside_continuous_window')
    if not previous or any(current.get(k)!=previous.get(k) for k in ('pid','release')):
        return dict(result,reason='no_same_generation_window')
    a=current.get('book_send_hotpath',{});b=previous.get('book_send_hotpath',{})
    try:
        pairs=[(a['streaming']['count'],b['streaming']['count']),
               (a['streaming']['ge_1ms'],b['streaming']['ge_1ms']),
               (a['unverified'],b['unverified']),(a['trace_rejected'],b['trace_rejected'])]
    except (KeyError,TypeError):return result
    if any(type(x) is not int or type(y) is not int or y<0 or x<y for x,y in pairs):
        return dict(result,reason='invalid_gateway_counters')
    count,bad,unknown,rejected=[x-y for x,y in pairs]
    if bad>count:return dict(result,reason='invalid_gateway_counters')
    if unknown or rejected:return dict(result,status='FAIL',reason='gateway_timing_evidence_lost',unverified=unknown,trace_rejected=rejected)
    if bad:return dict(result,status='FAIL',reason='gateway_event_at_or_above_1ms',new_samples=count,ge_1ms=bad)
    if count<100:return dict(result,reason='insufficient_streaming_versions',new_samples=count)
    return dict(result,status='PASS',reason='all_observed_streaming_versions_lt_1ms',new_samples=count,ge_1ms=0)
