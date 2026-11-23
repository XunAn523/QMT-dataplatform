"""Verify pinned QMT discrepancy receipts for published, unadjusted minute rows."""
import hashlib
import json
import re

from reviewed_source_quality import PINNED, RECEIPTS, STATUS


def verify_reviewed_minute_rows(rows, period, day, receipt_root=RECEIPTS):
    if period not in ('1m', '5m'):
        raise ValueError('Unsupported reviewed minute period')
    groups = {}
    for row in rows:
        if (row['trade_date'] != day or row['quality_status'] != STATUS
                or not re.fullmatch(r'[0-9a-f]{64}', row['source_row_hash'])):
            raise ValueError('Unreviewed minute source identity or quality')
        groups.setdefault((row['run_id'], row['symbol']), []).append(row)

    evidence = []
    for (run, symbol), group in sorted(groups.items()):
        if run not in PINNED:
            raise ValueError('Unreviewed discrepancy batch: ' + run)
        if (len({row['bar_time'] for row in group}) != len(group)
                or len({row['source_row_hash'] for row in group}) != len(group)):
            raise ValueError('Duplicate reviewed minute time or row hash: ' + run)
        path = receipt_root / (run + '.json')
        raw = path.read_bytes()
        checksum = hashlib.sha256(raw).hexdigest()
        if checksum != PINNED[run]:
            raise ValueError('Reviewed receipt hash changed: ' + run)
        receipt = json.loads(raw)
        scope = receipt.get('scope', {})
        audit = receipt.get('audit', {})
        reconciliation = audit.get('reconciliation', {})
        review = reconciliation.get('source_quality_review', {})
        diff = reconciliation.get('exact_signature_diff', {})
        if (receipt.get('status') != 'BACKFILL_VERIFIED'
                or receipt.get('run_id') != run
                or scope.get('trade_date') != day.replace('-', '')
                or scope.get('symbols') != [symbol]
                or period not in scope.get('periods', [])
                or 'none' not in scope.get('adjustments', [])
                or audit.get('status') != 'PASS'
                or audit.get('ack_eligible') is not True
                or diff.get('actual_only') != 0 or diff.get('expected_only') != 0
                or reconciliation.get('route_rows', {}).get(period + '/none') != len(group)
                or review.get('symbol') != symbol
                or review.get('date') != day.replace('-', '')
                or review.get('quality_status') != STATUS
                or review.get('manifest_sha256') != receipt.get('manifest_sha256')
                or review.get('changed_routes') != []):
            raise ValueError('Reviewed minute receipt scope/audit mismatch: ' + run)
        source_digest = hashlib.sha256(''.join(
            json.dumps(row, sort_keys=True, separators=(',', ':')) + '\n'
            for row in sorted(group, key=lambda item: item['bar_time'])
        ).encode()).hexdigest()
        evidence.append(dict(period=period, date=day, symbol=symbol,
            run_id=run, rows=len(group), quality_status=STATUS,
            receipt_path=str(path), receipt_sha256=checksum,
            source_rows_sha256=source_digest,
            note='Original QMT values retained; cross-period difference remains.'))
    return evidence
