#coding:gbk
"""Reviewed suspension evidence; no inferred dates and no fabricated K-lines."""
import hashlib
import json

from . import backfill_flow_state as flow

EVIDENCE = {
    'symbol': '688027.SH', 'start_date': '20240306', 'end_date': '20240311',
    'resume_date': '20240312', 'reviewed_at': '20260910',
    'sources': [
        'https://epaper.stcn.com/con/202403/06/content_2597733.html',
        'https://paper.cnstock.com/html/2024-03/12/content_1885572.htm',
    ],
    'finding': 'Issuer announcements: suspended from March 6; resumed March 12, 2024.',
}


def evidence_for(task):
    if (task['symbol'] == EVIDENCE['symbol'] and
            EVIDENCE['start_date'] <= task['date'] <= EVIDENCE['end_date']):
        return dict(EVIDENCE)
    return None


def validate_empty(text, task):
    report = json.loads(text)
    if (report.get('symbol') != task['symbol'] or report.get('target_date') != task['date'] or
            report.get('status') != 'PROBE_COMPLETE_REQUIRES_REVIEW'):
        raise ValueError('invalid suspension source report')
    legacy = ('total_rows', 'total_bytes', 'historical_calendar')
    if any(field in report for field in legacy):
        if (not all(field in report for field in legacy) or
                report['total_rows'] != 0 or report['total_bytes'] != 0 or
                report['historical_calendar'].get('000001.SH') != [task['date']]):
            raise ValueError('invalid suspension source report')
    elif (report.get('symbols') != [task['symbol']] or
            report.get('completed_symbols') != [task['symbol']]):
        raise ValueError('invalid day batch suspension source report')
    routes = report.get('routes', [])
    expected = {p + '_' + a for p in ('1m', '5m', '15m', '30m', '1h', '1d')
                for a in ('none', 'qfq', 'hfq')}
    if len(routes) != 18 or {r.get('route') for r in routes} != expected:
        raise ValueError('incomplete suspension routes')
    for r in routes:
        if (r.get('symbol') != task['symbol'] or r.get('rows') != 0 or
                r.get('empty') != [task['symbol']] or r.get('missing') != [] or
                any(r.get(k) is not None for k in ('file', 'sha256', 'first', 'last', 'schema'))):
            raise ValueError('nonempty or missing suspension route')


def request(plan, task, record):
    evidence = evidence_for(task)
    if evidence is None or record['status'] != 'EMPTY_REQUIRES_REVIEW':
        raise ValueError('unreviewed suspension')
    with open(record['report_path'], 'rb') as stream:
        raw = stream.read()
    if hashlib.sha256(raw).hexdigest() != record['report_sha256']:
        raise ValueError('suspension source hash changed')
    value = dict(flow.identity(plan, task, record['report_sha256']),
                 kind='SUSPENSION_EMPTY', source_text=raw.decode('utf-8'), evidence=evidence,
                 run_id='backfill_' + task['date'] + '_' + record['report_sha256'][:16])
    value['manifest_sha256'] = flow.canonical({'report_sha256': value['report_sha256'],
                                              'evidence': evidence, 'kind': value['kind']})
    validate_request(value)
    return value


def validate_request(value):
    if value.get('kind') != 'SUSPENSION_EMPTY' or value.get('evidence') != evidence_for(value) or value.get('evidence') is None:
        raise ValueError('suspension evidence not locally approved')
    if hashlib.sha256(value['source_text'].encode('utf-8')).hexdigest() != value['report_sha256']:
        raise ValueError('suspension source hash mismatch')
    validate_empty(value['source_text'], value)
    if value['manifest_sha256'] != flow.canonical({'report_sha256': value['report_sha256'],
                                                  'evidence': value['evidence'], 'kind': value['kind']}):
        raise ValueError('suspension manifest mismatch')
