"""Capture finished QMT period bars; no database writes or cache deletion."""
from datetime import date, datetime
import hashlib
import json
import re

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS
from historical.hikyuu.ingest.recent_market_calendar import validate as validate_calendar
from historical.hikyuu.ingest.recent_market_periods import LONG_TABLES, ZONE, period_bounds


def expected_closed_periods(plan, calendar, code, captured_at):
    if (not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code)
            or code not in {row['symbol'] for row in plan['securities']}):
        raise ValueError('Security outside recent plan')
    if not isinstance(captured_at, datetime) or captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError('Capture time must include timezone')
    calendar = validate_calendar(calendar)
    local_day = captured_at.astimezone(ZONE).date()
    market_days = [d for d in calendar['markets'][code[-2:]]['days'] if plan['start'] <= d <= plan['end']]
    output = {}
    for table, period in LONG_TABLES.items():
        groups = {}
        for day in market_days:
            first, last = period_bounds(table, day)
            # A period extending past the calendar evidence remains outside the
            # historical snapshot even if it closes while this run is paused.
            if last >= local_day or last.isoformat() > calendar['end']:
                continue
            if calendar['start'] > first.isoformat():
                raise ValueError('Calendar does not cover closed ' + table + ' period')
            groups.setdefault((first, last), []).append(day)
        output[period] = [dict(start=first.isoformat(), end=last.isoformat(), trade_day=max(days))
                          for (first, last), days in sorted(groups.items())]
    return output


def capture(api, code, plan, calendar, captured_at):
    """Return raw native period data and its immutable capture manifest."""
    targets = expected_closed_periods(plan, calendar, code, captured_at)
    all_windows = [item for values in targets.values() for item in values]
    files, reports = {}, []
    download_status = 'NOT_NEEDED'
    if all_windows:
        first = min(item['start'] for item in all_windows).replace('-', '')
        last = max(item['end'] for item in all_windows).replace('-', '')
        try:
            api.download_history_data(code, '1d', first+'000000', last+'235959', incrementally=False)
            download_status = 'REQUEST_RETURNED'
        except Exception as exc:
            download_status = 'REQUEST_FAILED'
            download_error = type(exc).__name__
    for table, period in LONG_TABLES.items():
        expected = targets[period]
        entry = dict(table=table, period=period, targets=expected)
        if not expected:
            entry['status'] = 'NO_CLOSED_PERIOD_IN_SCOPE'
        elif download_status != 'REQUEST_RETURNED':
            entry.update(status='DOWNLOAD_REQUIRES_REVIEW', error_type=download_error)
        else:
            try:
                start = min(item['start'] for item in expected).replace('-', '') + '000000'
                response = api.get_market_data_ex(FIELDS, [code], period=period, start_time=start, end_time='',
                                                  count=-1, dividend_type='none', fill_data=False)
                frame = response.get(code) if isinstance(response, dict) else None
                if frame is None or not set(FIELDS).issubset(frame.columns):
                    raise ValueError('No complete period frame')
                labels = [str(value) for value in frame.index]
                wanted = {item['end'].replace('-', '') for item in expected}
                selected = [index for index, label in enumerate(labels) if label in wanted]
                captured_labels = [labels[index] for index in selected]
                if captured_labels != sorted(set(captured_labels)):
                    raise ValueError('Duplicate or unordered period source label')
                selected_frame = frame.iloc[selected]
                raw = selected_frame.to_csv(index=True, index_label='source_index').encode('utf-8')
                if len(raw) > 20 * 1024 * 1024:
                    raise ValueError('Source period evidence too large')
                filename = period + '-raw.csv'
                files[filename] = raw
                entry.update(status='SOURCE_CAPTURED_NOT_ACCEPTED', file=filename,
                             sha256=hashlib.sha256(raw).hexdigest(), labels=captured_labels,
                             missing_labels=sorted(wanted - set(captured_labels)))
            except Exception as exc:
                entry.update(status='SOURCE_REQUIRES_REVIEW', error_type=type(exc).__name__)
        reports.append(entry)
    report = dict(schema='terminal-recent-closed-source-v1', code=code, start=plan['start'], end=plan['end'],
                  captured_at=captured_at.isoformat(), adjustment='none', fill_data=False,
                  volume_policy='SOURCE_UNCHANGED', periods=reports, download_status=download_status,
                  production_writes=False, cache_deleted=False, historical_asof_verified=False)
    return report, files


def bundle_files(report, raw):
    """Create a content-addressed archive input; receiver must revalidate it."""
    if (report.get('schema') != 'terminal-recent-closed-source-v1' or report.get('adjustment') != 'none'
            or report.get('volume_policy') != 'SOURCE_UNCHANGED' or report.get('production_writes') is not False
            or report.get('cache_deleted') is not False or report.get('historical_asof_verified') is not False):
        raise ValueError('Invalid closed source report')
    files = dict(raw)
    expected = {item['file'] for item in report['periods'] if 'file' in item}
    if set(files) != expected:
        raise ValueError('Closed source file inventory differs')
    for item in report['periods']:
        if 'file' in item and hashlib.sha256(files[item['file']]).hexdigest() != item['sha256']:
            raise ValueError('Closed source digest differs')
    files['manifest.json'] = json.dumps(report, sort_keys=True, ensure_ascii=True, separators=(',', ':')).encode()
    manifest = dict(schema='terminal-recent-closed-bundle-v1', code=report['code'],
                    files={name:dict(bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
                           for name, data in sorted(files.items())})
    files['bundle.json'] = json.dumps(manifest, sort_keys=True, ensure_ascii=True, separators=(',', ':')).encode()
    return files
