"""Isolated-only rehearsal of same-key long-period revisions."""
import json
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_scratch_publication import _normalize, _save, digest
from historical.hikyuu.ingest.long_period_revision_plan import TABLES, plan_revision, validate_row


def revise(db, table, code, candidate, *, as_of, snapshot_sha256, prior_receipt, directory):
    """Exercise guarded mutation in a caller-owned scratch database; never retry an uncertain send."""
    if table not in TABLES or not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code):
        raise ValueError('Invalid revision target')
    validate_row(candidate)
    number, market = code.split('.')
    if candidate['code'] != number or candidate['market'] != market:
        raise ValueError('Candidate identity mismatch')
    key = ("market='"+market+"' AND code='"+number+"' AND date=toDateTime("+str(candidate['date'])+")")
    query = ('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume '
             'FROM hku_data.'+table+' WHERE '+key+' ORDER BY date LIMIT 2')
    def read():
        return [_normalize(row,code) for row in db.rows(query)]
    control = Path(directory)
    control.mkdir(parents=True,exist_ok=True)
    if control.is_symlink() or not control.is_dir(): raise ValueError('Invalid journal directory')
    marker, receipt = control/'attempt.json', control/'completed.json'
    identity = dict(table=table, code=code, candidate_sha256=digest(candidate), as_of=as_of,
                    snapshot_sha256=snapshot_sha256, prior_receipt_sha256=digest(prior_receipt))
    if marker.exists():
        prior = json.loads(marker.read_text(encoding='utf-8'))
        if prior.get('identity') != identity or prior.get('status') != 'VERIFIED' or not receipt.is_file():
            raise ValueError('Existing mutation requires reconciliation; no retry')
        done = json.loads(receipt.read_text(encoding='utf-8'))
        if done.get('identity') != identity or read() != [candidate]:
            raise ValueError('Verified mutation no longer matches')
        return dict(done,replay=True,mutations_this_run=0)
    before = read()
    plan = plan_revision(table,candidate,before,as_of=as_of,snapshot_sha256=snapshot_sha256,
                         prior_receipt=prior_receipt)
    if plan['status'] != 'GUARDED_REVISION_CANDIDATE':
        raise ValueError('Revision not eligible: '+plan['status'])
    if read() != before:
        raise ValueError('Target changed before mutation')
    fields = ('open','high','low','close','amount','volume')
    guard = ' AND '.join(field+'='+str(before[0][field]) for field in fields)
    updates = ','.join(field+'='+str(candidate[field]) for field in fields)
    _save(marker,dict(status='MUTATION_PENDING_OR_ATTEMPTED',identity=identity,
                      before_sha256=digest(before[0])))
    db.query('ALTER TABLE hku_data.'+table+' UPDATE '+updates+' WHERE '+key+' AND '+guard+
             ' SETTINGS mutations_sync=2')
    if read() != [candidate]:
        raise ValueError('Mutation postimage differs; no retry')
    result = dict(status='SCRATCH_REVISION_VERIFIED',identity=identity,before_sha256=digest(before[0]),
                  after_sha256=digest(candidate),production_writes=False)
    _save(receipt,result)
    _save(marker,dict(status='VERIFIED',identity=identity))
    return dict(result,replay=False,mutations_this_run=1)
