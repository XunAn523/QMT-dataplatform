"""Capture one symbol's daily candidate in memory; never publish or delete.

The caller must hold the shared terminal symbol lock, validate the trading
calendar and deploy a cooperating history worker before calling this module.
"""
from datetime import date, datetime, timedelta, timezone
import hashlib
import re

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS
from historical.hikyuu.ingest.daily_suspension import capture_evidence
from historical.hikyuu.ingest.terminal_long_period_evidence import natural_period_end

SHANGHAI = timezone(timedelta(hours=8))
INTRADAY = ('1m','5m','15m','30m','1h','2h')
LONG = ('1w','1mon','1q','1hy','1y')
BASE_DOWNLOADS = ('1m','5m','1h','1d')


def _query_with_retry(api, code, period, start, end):
    """Retry transient terminal query failures once; never infer a suspension."""
    for attempt in range(2):
        try:
            response = api.get_market_data_ex(FIELDS,[code],period=period,start_time=start,end_time=end,
                                             count=-1,dividend_type='none',fill_data=False)
            frame = response.get(code) if isinstance(response,dict) else None
            if (frame is not None and not getattr(frame, 'empty', False)) or attempt:
                return frame
        except (ConnectionError, TimeoutError, OSError, RuntimeError):
            if attempt:
                raise


def collect_candidate(api, code, trade_day, captured_at):
    if not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid security code')
    if not isinstance(trade_day, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', trade_day):
        raise ValueError('Expected ISO trade date')
    day = date.fromisoformat(trade_day)
    if day.year < 2020:
        raise ValueError('Trade date predates supported daily scope')
    if not isinstance(captured_at, datetime) or captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError('Capture time must include timezone')
    local = captured_at.astimezone(SHANGHAI)
    if local.date() < day:
        raise ValueError('Capture predates requested trade date')
    if local.date() == day and (local.hour,local.minute) < (15,30):
        raise ValueError('Same-day capture starts at 15:30 Asia/Shanghai')
    compact = day.strftime('%Y%m%d')
    downloads = []
    for period in BASE_DOWNLOADS:
        try:
            api.download_history_data(code, period, compact+'000000', compact+'235959', incrementally=False)
            downloads.append(dict(period=period,status='REQUEST_RETURNED'))
        except Exception as exc:
            downloads.append(dict(period=period,status='REQUEST_FAILED',error_type=type(exc).__name__,
                                  message=str(exc)[:200]))
    reports, files = [], {}
    def retain(period, frame, suffix):
        raw = frame.to_csv(index=True,index_label='source_index').encode('utf-8')
        if len(raw) > 20*1024*1024:
            raise ValueError('Source response exceeds bounded evidence size')
        name = period+suffix+'.csv'
        files[name] = raw
        return dict(file=name,sha256=hashlib.sha256(raw).hexdigest())

    for period in (*INTRADAY,'1d',*LONG):
        if period in LONG and local.date() != day:
            reports.append(dict(period=period,status='RETROSPECTIVE_ASOF_UNAVAILABLE',rows=0))
            continue
        start = (str(day.year-1)+'0101000000') if period in LONG else compact+'000000'
        end = '' if period in LONG else compact+'235959'
        try:
            frame = _query_with_retry(api, code, period, start, end)
            if frame is None:
                reports.append(dict(period=period,status='NO_FRAME_UNRESOLVED',rows=0))
                continue
            if not set(FIELDS).issubset(frame.columns):
                reports.append(dict(period=period,status='MISSING_FIELDS_REVIEW',rows=len(frame),
                                    **retain(period,frame,'-full-response')))
                continue
            expected = natural_period_end(period,day).strftime('%Y%m%d') if period in LONG else compact
            indices = [str(i) for i in frame.index]
            selected = [i for i,index in enumerate(indices) if (index == expected if period in LONG else index[:8] == expected)]
            if not selected:
                reports.append(dict(period=period,status='EXPECTED_LABEL_NOT_RETURNED',rows=0,
                                    expected=expected,last_source_index=indices[-1] if indices else None,
                                    **retain(period,frame,'-full-response')))
                continue
            if period in LONG and len(selected) != 1:
                reports.append(dict(period=period,status='DUPLICATE_LABEL_REVIEW',rows=len(selected),expected=expected,
                                    **retain(period,frame,'-full-response')))
                continue
            subset = frame.iloc[selected]
            selected_indices = [indices[i] for i in selected]
            expected_format = r'[0-9]{14}' if period in INTRADAY else r'[0-9]{8}'
            invalid = (len(selected_indices) != len(set(selected_indices))
                       or any(not re.fullmatch(expected_format, value) for value in selected_indices)
                       or selected_indices != sorted(selected_indices))
            reports.append(dict(period=period,status='SOURCE_INDEX_REVIEW' if invalid else 'SOURCE_CAPTURED_NOT_ACCEPTED',
                                rows=len(subset),**retain(period,subset,'-raw'),
                                first_index=indices[selected[0]],last_index=indices[selected[-1]],
                                source_period_label=expected))
        except Exception as exc:
            reports.append(dict(period=period,status='QUERY_ERROR_REVIEW',rows=0,
                                error_type=type(exc).__name__,message=str(exc)[:200]))
    report = dict(schema='terminal-daily-market-candidate-v1',status='SOURCE_CAPTURED_NOT_ACCEPTED',
                code=code,trade_day=trade_day,captured_at=captured_at.isoformat(),
                adjustment='none',fill_data=False,volume_policy='SOURCE_UNCHANGED',
                trading_calendar_verified=False, historical_asof_verified=False,
                database_written=False,cache_deleted=False,downloads=downloads,periods=reports)
    evidence = capture_evidence(api, code, trade_day, captured_at, downloads, reports)
    if evidence is not None:
        report['suspension_evidence'] = evidence
    return report, files
