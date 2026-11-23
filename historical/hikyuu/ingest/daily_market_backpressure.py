"""Bound unconfirmed daily deliveries and validate their server results."""
from collections import Counter
import re
import time

from historical.hikyuu.ingest.market_daily_schedule import PERIODS


def validate_result(result, plan_sha, day, code, digest):
    if (not isinstance(result,dict) or result.get('schema')!='terminal-daily-symbol-result-v1'
            or (result.get('plan_sha256'),result.get('trade_day'),result.get('code'),result.get('bundle_sha256'))
               != (plan_sha,day,code,digest)
            or result.get('cache_cleanup_authorized') is not False
            or result.get('status') not in ('SYMBOL_VERIFIED','SYMBOL_PARTIAL_REQUIRES_REVIEW','SYMBOL_REQUIRES_REVIEW')):
        raise ValueError('Invalid daily server result: '+code)
    if ('source_attempt' in result and (not isinstance(result['source_attempt'],str)
            or not re.fullmatch(r'[0-9a-f]{32}',result['source_attempt']))):
        raise ValueError('Invalid daily source attempt: '+code)
    if result['status']=='SYMBOL_VERIFIED':
        periods=result.get('periods')
        if (not isinstance(periods,list) or len(periods)!=len(PERIODS)
                or {item.get('table') for item in periods if isinstance(item,dict)}!={table for table,_ in PERIODS}
                or any(not isinstance(item,dict) or item.get('status')!='VERIFIED' for item in periods)
                or (type(result.get('production_writes')) is not bool
                    and not (result.get('production_writes') == 'UNKNOWN'
                             and any(item.get('recovered_from_unknown_outcome') is True
                                     for item in periods)))):
            raise ValueError('Invalid verified daily result: '+code)


class DeliveryWindow:
    def __init__(self, plan_sha, day, limit, read_result, check_running, report, *,
                 clock=time.monotonic, sleep=time.sleep, stall_seconds=900, refresh=None,
                 exclude_blocked_polls=False):
        if not re.fullmatch(r'[0-9a-f]{64}',plan_sha) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',day):
            raise ValueError('Invalid delivery window identity')
        if type(limit) is not int or not 1<=limit<=256: raise ValueError('Invalid pending limit')
        self.plan_sha,self.day,self.limit=plan_sha,day,limit
        self.read_result,self.check_running,self.report=read_result,check_running,report
        self.clock,self.sleep,self.stall_seconds=clock,sleep,stall_seconds
        self.refresh=refresh
        self.exclude_blocked_polls=exclude_blocked_polls
        self.pending={}
        self.counts=Counter()

    def add(self,code,digest):
        if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code) or not re.fullmatch(r'[0-9a-f]{64}',digest):
            raise ValueError('Invalid delivery identity')
        if digest in self.pending: raise ValueError('Duplicate pending delivery')
        self.pending[digest]=code

    def poll(self, max_results=None):
        self.check_running()
        if self.refresh is not None: self.refresh()
        done=[]
        for digest,code in list(self.pending.items()):
            result=self.read_result(digest)
            if result is None: continue
            validate_result(result,self.plan_sha,self.day,code,digest)
            status='ACK_VERIFIED' if result['status']=='SYMBOL_VERIFIED' else 'ACK_REQUIRES_REVIEW'
            self.counts[status]+=1
            done.append(digest)
            if status != 'ACK_VERIFIED': self.report(dict(status=status,code=code,bundle_sha256=digest))
            if max_results is not None and len(done)>=max_results: break
        for digest in done: del self.pending[digest]
        return len(done)

    def wait(self, *, drain=False):
        last_progress=self.clock()
        last_report=last_progress-30
        while len(self.pending) > (0 if drain else self.limit-1):
            poll_started=self.clock()
            progress=self.poll(max_results=None if drain else 1)
            poll_finished=self.clock()
            if progress:
                last_progress=poll_finished
            elif self.exclude_blocked_polls and poll_finished-poll_started>=30:
                last_progress+=poll_finished-poll_started
            if len(self.pending) <= (0 if drain else self.limit-1): break
            now=self.clock()
            if now-last_progress >= self.stall_seconds:
                raise TimeoutError('Daily server confirmations stalled; delivered bundles retained')
            if now-last_report >= 30:
                self.report(dict(status='DAILY_ACK_WAIT',pending=len(self.pending),counts=dict(self.counts)))
                last_report=now
            self.sleep(2)
