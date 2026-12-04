"""Review and optionally clear one exception after the corresponding lane stopped.

The same OS ownership lock excludes active lane writers. Review evidence is
retained locally; no bulk delete or day-end exception deletion is provided.
"""
import argparse
from pathlib import Path
import re
import json
import sqlite3
from hashlib import sha256

from realtime.split_runtime.config import load_config
from realtime.split_runtime.infra import ProcessOwner, encode
from realtime.split_runtime.storage import ExceptionLog, RealtimeStorage


def review_one(config, *, lane, incident_id, reviewer, clear=False):
    from realtime.split_runtime.service import backend
    if lane not in {'l1', 'l2'} or not re.fullmatch(r'[0-9a-f]{32,64}', incident_id):
        raise ValueError('exact lane and incident ID required')
    owner = ProcessOwner(Path(config['root']), lane)
    log = None
    try:
        if lane == 'l2':
            from realtime.split_runtime.l2_audit_store import SegmentedL2Log
            log = SegmentedL2Log(owner)
        else:log = ExceptionLog(owner)
        def lookup():
            return log.get(incident_id) if lane=='l2' else log.db.execute(
                'SELECT 1 FROM incidents WHERE id=?',(incident_id,)).fetchone()
        aggregate_path = owner.root / (lane + '-exception-aggregates.sqlite3')
        if lane=='l1' and lookup() is None and aggregate_path.is_file():
            aggregate_log = ExceptionLog(owner, aggregate=True)
            if aggregate_log.db.execute('SELECT 1 FROM incidents WHERE id=?', (incident_id,)).fetchone() is not None:
                log.close()
                log = aggregate_log
            else:
                aggregate_log.close()
        storage = RealtimeStorage(backend(config), owner)
        if lookup() is None:
            table = lane + '_exceptions'
            response = storage.backend._query(f'SELECT DISTINCT * FROM {storage.backend._database}.{table} '
                'WHERE incident_id={id:String} LIMIT 8 FORMAT JSONEachRow', {'param_id': incident_id})
            rows = [json.loads(line) for line in response.splitlines() if line]
            if not rows:
                raise ValueError('unknown incident')
            for row in rows:
                for name in ('recorded_at_utc_ns', 'reviewed', 'reviewed_at_utc_ns'):
                    if isinstance(row[name], str):
                        row[name] = int(row[name])
                supplied = row['content_sha256']
                content = {key: value for key, value in row.items() if key != 'content_sha256'}
                hashes = {sha256(json.dumps(content, sort_keys=True, separators=(',', ':'), ensure_ascii=mode).encode()).hexdigest() for mode in (False, True)}
                if row['incident_id'] != incident_id or supplied not in hashes:
                    raise ValueError('invalid exception readback')
            rows.sort(key=lambda row: (row['incident_state'] == 'APPLIED', row['reviewed_at_utc_ns'] or 0), reverse=True)
            log.import_row(rows[0])
        row = log.review(incident_id, reviewer)
        if storage.write('exception:review', dict(lane=lane, row=row)) != 'CONFIRMED':
            raise RuntimeError('review not confirmed in ClickHouse; retained locally')
        log.confirm(row)
        if clear:
            table = lane + '_exceptions'
            storage.backend._query(f'ALTER TABLE {storage.backend._database}.{table} DELETE '
                'WHERE incident_id={id:String} SETTINGS mutations_sync=2', {'param_id': incident_id})
            count = storage.backend._query(f'SELECT count() FROM {storage.backend._database}.{table} '
                'WHERE incident_id={id:String} FORMAT TabSeparated', {'param_id': incident_id})
            if int(count.strip()) != 0:
                raise RuntimeError('exception deletion not confirmed')
            log.clear_reviewed(incident_id)
            details = json.loads(row['details'])
            if lane == 'l1' and isinstance(details, dict) and {'session_id', 'generation', 'loss'} <= set(details):
                tag = sha256(encode((details['session_id'], details['generation']))).hexdigest()[:24]
                root = owner.root / ('l1-exception-spool-' + tag)
                if root.exists():
                    if root.is_symlink() or (root / 'l1-exceptions.sqlite3').is_symlink():
                        raise ValueError('exception spool symlink rejected')
                    marker = json.loads((root / 'ownership.json').read_text())
                    if marker != dict(schema='l1-exception-spool.v3', session_id=details['session_id'], generation=details['generation']):
                        raise ValueError('exception spool ownership mismatch')
                    with sqlite3.connect(root / 'l1-exceptions.sqlite3') as connection:
                        connection.execute('DELETE FROM incidents WHERE incident_id=?', (incident_id,))
        return {'incident_id': incident_id, 'reviewed': True, 'cleared': clear}
    finally:
        if log is not None:
            log.close()
        owner.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    parser.add_argument('--lane', required=True, choices=('l1', 'l2'))
    parser.add_argument('--incident-id', required=True)
    parser.add_argument('--reviewer', required=True)
    parser.add_argument('--clear-reviewed', action='store_true')
    args = parser.parse_args(argv)
    import json
    print(json.dumps(review_one(load_config(args.config), lane=args.lane, incident_id=args.incident_id,
        reviewer=args.reviewer, clear=args.clear_reviewed)))


if __name__ == '__main__':
    main()
