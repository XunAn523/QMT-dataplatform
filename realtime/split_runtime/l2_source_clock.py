"""Source-owned L2 session progress. No host clock is imported or consulted."""
from datetime import date
import json

from realtime.split_runtime.protocol import day_of,timestamp

SCHEMA='l2-source-timeline.v1'
POLICY='l2-source-time-only.v1'


def raw_source_time_ns(raw,*,_document=None):
    """Read the same source event field used by the QMT normalizer.

    Needed by the daily owner before it opens a source-date namespace. The
    normalizer still validates the complete event before any Book mutation.
    This dispatch work remains inside the measured receive-to-worker stage.
    """
    event=getattr(raw,'l2_book_event',None) or getattr(raw,'l2_update',None)
    if event is not None:
        value=event.event_time_ns
    else:
        try:value=(_document if _document is not None else json.loads(raw.raw_payload)).get('event_time_ns')
        except (AttributeError,ValueError,TypeError,UnicodeError):return None
    if type(value) is not int or value<=0:return None
    try:day_of(value)
    except (ValueError,OverflowError,OSError):return None
    return value


class L2SourceClock:
    def __init__(self,day):
        if date.fromisoformat(day).isoformat()!=day:raise ValueError('explicit source trading day required')
        self.day=day
        self._close_ns=timestamp(day,15,0,3)
        self.max_source_time_ns=None

    @property
    def closed(self):
        return self.max_source_time_ns is not None and self.max_source_time_ns>=self._close_ns

    def observe(self,value):
        if type(value) is not int or value<=0:return False
        try:
            if day_of(value)!=self.day:return False
        except (ValueError,OverflowError,OSError):return False
        before=self.closed
        self.max_source_time_ns=max(self.max_source_time_ns or value,value)
        return self.closed and not before

    def snapshot(self):
        return dict(schema=SCHEMA,policy_revision=POLICY,day=self.day,
                    max_source_time_ns=self.max_source_time_ns,closed=self.closed)

    def restore(self,value):
        if (not isinstance(value,dict) or set(value)!={'schema','policy_revision','day','max_source_time_ns','closed'}
                or value['schema']!=SCHEMA or value['policy_revision']!=POLICY or value['day']!=self.day):
            raise ValueError('invalid source timeline identity')
        candidate=L2SourceClock(self.day)
        source=value['max_source_time_ns']
        if source is not None:
            candidate.observe(source)
            if candidate.max_source_time_ns is None:raise ValueError('invalid source timeline timestamp')
        if type(value['closed']) is not bool or value['closed']!=candidate.closed:
            raise ValueError('source timeline close flag contradicts source time')
        if candidate.max_source_time_ns is not None:self.observe(candidate.max_source_time_ns)
