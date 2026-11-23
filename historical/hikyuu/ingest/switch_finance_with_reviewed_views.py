"""Exchange historyfinance only after pinned isolated-view rehearsal and sample checks."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db
from test_qmt_isolated import docker
from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import BASE, CopyDB
from historical.hikyuu.ingest.rehearse_finance_view_exchange import VIEWS, verify_transition
from historical.hikyuu.ingest.switch_hikyuu_cold_tables import SWITCH, exchange_one


class FinanceViewReview:
    def __init__(self, captured):
        self.captured = {r['name']: r for r in captured if r['name'] in VIEWS}
        if set(self.captured) != set(VIEWS):
            raise ValueError('Missing captured view definitions')

    def check_references(self, references):
        if set(references) != {'hku_base.' + name for name in VIEWS} or len(references) != len(VIEWS):
            raise ValueError('View dependencies differ from isolated rehearsal')

    def snapshot(self, db):
        views = db.rows("SELECT name,engine,uuid,create_table_query FROM system.tables "
                        "WHERE database='hku_base' AND name IN ('historyfinance_v','historyfinance_wide') ORDER BY name")
        if {r['name']: r for r in views} != self.captured:
            raise ValueError('View identity or definition changed since isolated rehearsal')
        result = {}
        for name in VIEWS:
            columns = db.rows("SELECT name FROM system.columns WHERE database='hku_base' AND `table`='" + name + "'")
            if not {'market', 'code'}.issubset({row['name'] for row in columns}):
                raise ValueError('View sample cannot be bounded by market and code: ' + name)
            rows = db.rows('SELECT count() AS rows,'
                           'toString(sum(toUInt128(cityHash64(tuple(*))))) AS city_sum,'
                           'toString(sum(toUInt128(sipHash64(tuple(*))))) AS sip_sum '
                           'FROM hku_base.' + name + " WHERE market='SH' AND code='600000'")
            if len(rows) != 1 or int(rows[0]['rows']) < 1:
                raise ValueError('Expected finance-view sample is empty: ' + name)
            result[name] = rows[0]
        return result


def validate_rehearsal(view_bytes, captured, rehearsal):
    if (rehearsal.get('status') != 'FINANCE_VIEW_EXCHANGE_REHEARSAL_PASSED'
            or rehearsal.get('production_writes') is not False or rehearsal.get('scratch_removed') is not True
            or rehearsal.get('view_report_sha256') != hashlib.sha256(view_bytes).hexdigest()
            or set(rehearsal.get('views', [])) != set(VIEWS)):
        raise ValueError('Isolated view rehearsal is incomplete or not bound to captured views')
    for name in VIEWS:
        verify_transition(rehearsal['before'][name], rehearsal['candidate_control'][name],
                          rehearsal['after_exchange'][name], rehearsal['after_rollback'][name])
    FinanceViewReview(captured)


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--view-report', required=True, type=Path)
    parser.add_argument('--rehearsal-report', required=True, type=Path)
    args = parser.parse_args()
    view_path = args.view_report.resolve(strict=True)
    rehearsal_path = args.rehearsal_report.resolve(strict=True)
    if BASE.resolve() not in view_path.parents or BASE.resolve() not in rehearsal_path.parents:
        raise ValueError('Evidence paths must be under the migration inventory')
    view_bytes = view_path.read_bytes()
    captured = json.loads(view_bytes)
    rehearsal = json.loads(rehearsal_path.read_text(encoding='utf-8'))
    validate_rehearsal(view_bytes, captured, rehearsal)
    source_records = [r for r in captured if r.get('name') == 'historyfinance']
    copy_state = json.loads((BASE / 'cold_copies_20261102/hku_base.historyfinance/state.json').read_text(encoding='utf-8'))
    if len(source_records) != 1 or any(
            source_records[0].get(key) != copy_state['source'].get(key)
            for key in ('uuid', 'engine', 'create_table_query')):
        raise ValueError('Rehearsed finance source does not match the verified copy')
    marker = SWITCH / 'hku_base.historyfinance' / 'state.json'
    if marker.exists():
        raise ValueError('Finance switch already attempted; inspect the existing receipt')
    auth, _ = auth_and_db()
    db = CopyDB(auth)
    version = db.rows('SELECT version() AS version,timezone() AS timezone')[0]
    if (version != rehearsal['server'] or
            docker('inspect', 'quant-clickhouse', '--format', '{{.Image}}') != rehearsal['image']):
        raise ValueError('Production ClickHouse version, timezone or image differs from rehearsal')
    review = FinanceViewReview(captured)
    with (BASE / 'day_k_cold_copy.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = exchange_one(auth, db, 'hku_base', 'historyfinance', view_review=review)
    if result.get('status') != 'COLD_TABLE_SWITCH_VERIFIED':
        raise ValueError('Historical finance was not verified after exchange')
    final = json.loads(marker.read_text(encoding='utf-8'))
    if (not final.get('reviewed_views_before') or
            final.get('reviewed_views_before') != final.get('reviewed_views_after')):
        raise ValueError('Reviewed production-view comparison is missing or inconsistent')
    print(json.dumps(dict(status='FINANCE_COLD_SWITCH_VIEWS_VERIFIED', production_writes=True,
                          table='hku_base.historyfinance', live_disk='cold_hdd',
                          backup='hku_base.historyfinance_cold_copy_20261102', backup_disk='default',
                          views=list(VIEWS), view_sample=final['reviewed_views_after'],
                          client_rows=result.get('client_rows'), original_deleted=False,
                          report=str(marker)), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
