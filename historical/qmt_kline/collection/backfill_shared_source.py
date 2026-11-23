#coding:gbk
"""Versioned, batch-owned source files for historical day collection only."""
import os
import re
import uuid

from . import backfill_flow_state as flow

LEGACY_FORMAT = 'BATCH_ROUTE_CSV_V1'
FORMAT = 'BATCH_ROUTE_CSV_V2'
FORMATS = (LEGACY_FORMAT, FORMAT)
SWITCH_CONTRACT = 'backfill_shared_source_switch_v1'
SWITCH_FILE = 'shared_source_switch.json'


def _switch(plan, enabled, source_format=FORMAT):
    return {'contract': SWITCH_CONTRACT, 'task_id': plan['task_id'],
            'plan_sha256': flow.canonical(plan), 'source_format': source_format,
            'enabled': enabled}


def configured_format(root, plan):
    path = os.path.join(str(root), SWITCH_FILE)
    if not os.path.exists(path):
        return None
    value = flow.read(path)
    if value not in tuple(_switch(plan, enabled, source_format)
                          for source_format in FORMATS for enabled in (False, True)):
        raise ValueError('shared source switch changed')
    return value['source_format'] if value['enabled'] else None


def set_enabled(root, plan, enabled):
    if type(enabled) is not bool:
        raise ValueError('shared source switch must be boolean')
    if enabled:
        try:
            permit = flow.read(os.path.join(str(root), 'permit.json'))
        except (OSError, ValueError, KeyError, TypeError):
            raise ValueError('compatible source reader is not active')
        formats = permit.get('source_formats')
        if (permit.get('task_id') != plan['task_id'] or
                permit.get('plan_sha256') != flow.canonical(plan) or
                not isinstance(formats, list) or FORMAT not in formats):
            raise ValueError('compatible source reader is not active')
    value = _switch(plan, enabled)
    flow.save(os.path.join(str(root), SWITCH_FILE), value)
    return value


def safe_child(root, name):
    if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_.-]+', name) or name in ('.', '..'):
        raise ValueError('unsafe shared source name')
    path = os.path.abspath(os.path.join(root, name))
    current = path
    while True:
        if os.path.lexists(current):
            info = os.lstat(current)
            if os.path.islink(current) or getattr(info, 'st_file_attributes', 0) & 1024:
                raise ValueError('unsafe shared source link')
        parent = os.path.dirname(current)
        if parent == current:
            break
        current = parent
    return path


def source_path(report_path, report, row):
    if report.get('source_format') not in FORMATS:
        raise ValueError('unsupported shared source format')
    batch_root = os.path.dirname(os.path.dirname(os.path.abspath(report_path)))
    identity = flow.read(safe_child(batch_root, 'batch.json'))
    task = {'symbol': report['symbol'], 'date': report['target_date']}
    if (identity.get('source_format') != report.get('source_format') or
            flow.canonical(identity) != report.get('batch_sha256') or
            os.path.basename(batch_root) != 'batch_' + flow.canonical(identity)[:24] or
            task not in identity.get('tasks', [])):
        raise ValueError('shared source batch identity changed')
    path = safe_child(batch_root, row['file'])
    route = flow.read(safe_child(batch_root, row['route'] + '.json'))
    if row not in route.get('records', []) or row.get('symbol') != report['symbol']:
        raise ValueError('shared source route identity changed')
    return path


def verify(report_path, report, cache=None):
    if report.get('source_format') not in FORMATS:
        raise ValueError('unsupported shared source format')
    completed = report.get('collection_completed_at')
    if completed is not None:
        batch_root = os.path.dirname(os.path.dirname(os.path.abspath(report_path)))
        acquisition = flow.read(safe_child(batch_root, 'acquired.json'))
        if acquisition != {'timestamp': completed}:
            raise ValueError('shared source completion changed')
    for row in report['routes']:
        if not row.get('file'):
            continue
        path = source_path(report_path, report, row)
        key = (path, row['sha256'])
        if cache is None or key not in cache:
            if flow.digest(path) != row['sha256']:
                raise ValueError('shared source CSV changed')
            if cache is not None:
                cache[key] = True


def write_route(root, label, prepared):
    """Stream original frames without concatenation or dtype coercion."""
    groups = {}
    for record, frame in prepared:
        signature = (tuple(frame.columns), tuple(str(t) for t in frame.dtypes))
        groups.setdefault(signature, []).append((record, frame))
    for index, members in enumerate(groups.values()):
        filename = label + '_%02d.csv' % index
        path = safe_child(root, filename)
        temporary = path + '.' + uuid.uuid4().hex + '.partial'
        header = members[0][1].head(0).to_csv(index=False).encode('utf-8')
        offset = len(header)
        total_rows = sum(len(frame) for record, frame in members)
        with open(temporary, 'wb') as stream:
            stream.write(header)
            for record, frame in members:
                data = frame.to_csv(index=False, header=False).encode('utf-8')
                record.update(header_bytes=len(header), byte_start=offset,
                              byte_length=len(data))
                stream.write(data)
                offset += len(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        digest = flow.digest(path)
        for record, frame in members:
            record.update(file=filename, sha256=digest,
                          bytes=os.path.getsize(path), file_rows=total_rows)
