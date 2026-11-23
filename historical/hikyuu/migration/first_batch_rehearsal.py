"""Pinned first-day batch validation, before isolated MergeTree rehearsal."""
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path

from prepare_first_daily_batch import assemble, EPOCH

BATCH_NAME = 'first_daily_batch_oc87mtjj'
PINNED = {
    'qmt-source.jsonl': '79563ad9956d3fd6c7cd5468d1ea3bba1868c833c68eaa658df5821393c94774',
    'stock-snapshot.jsonl': '617b5247e92be7eea6e2e9088a79273f9468ab51b78aa688ebcb367e3f351dcf',
    'schema-snapshot.jsonl': '5cb000d9ed2b017b1227c6e14faa1b5d7b847b31d2d406d8fcc939799a193dcd',
    'day_k-candidate.jsonl': 'd7e461b595fb6078ae51956879a1d35fd3cc16bd124ca5edb2831f37685691a6',
}


def load_batch(base):
    folder = Path(base) / BATCH_NAME
    data = {}
    for name, digest in PINNED.items():
        content = (folder / name).read_bytes()
        if hashlib.sha256(content).hexdigest() != digest:
            raise ValueError('Pinned batch hash mismatch: ' + name)
        data[name] = [json.loads(line) for line in content.splitlines()]
    candidates, held, collisions, rounding = assemble(data['qmt-source.jsonl'], data['stock-snapshot.jsonl'], [])
    if candidates != data['day_k-candidate.jsonl'] or len(candidates) != 5251 or held or collisions:
        raise ValueError('Batch reconstruction failed')
    changes = []
    with localcontext() as ctx:
        ctx.prec = 60
        for source, target in zip(data['qmt-source.jsonl'], candidates):
            for field in ('open', 'high', 'low', 'close'):
                before = Decimal(source[field])
                error = Decimal(target[field]) / 1000 - before
                if error:
                    changes.append(dict(symbol=source['symbol'], field=field, source=str(before),
                                        converted=str(Decimal(target[field])/1000), error=str(error)))
                if abs(error) > Decimal('.0005'):
                    raise ValueError('Price error exceeds half target quantum')
    return candidates, data['schema-snapshot.jsonl'], dict(batch_directory=str(folder),
        candidate_sha256=PINNED['day_k-candidate.jsonl'], rounding=rounding,
        max_absolute_price_error=str(max((abs(Decimal(c['error'])) for c in changes), default=Decimal(0))),
        price_changes=changes)


def check_live_target(production, snapshot):
    live = production.rows("SELECT database,name,engine,create_table_query FROM system.tables WHERE database='hku_data' AND name='day_k'")
    saved = [r for r in snapshot if r['database'] == 'hku_data' and r['name'] == 'day_k']
    if live != saved or len(live) != 1 or live[0]['engine'] != 'MergeTree':
        raise ValueError('Production daily DDL changed since preparation')
    keys = production.rows("SELECT partition_key,sorting_key FROM system.tables WHERE database='hku_data' AND name='day_k'")[0]
    if keys != dict(partition_key='market', sorting_key='market, code, date'):
        raise ValueError('Unexpected daily partition/order keys')
    rows = production.rows(f'SELECT count() AS n FROM hku_data.day_k WHERE date >= toDateTime({EPOCH}) AND date < toDateTime({EPOCH + 86400})')
    if int(rows[0]['n']) != 0:
        raise ValueError('Target day no longer empty; stop for reconciliation')


if __name__ == '__main__':
    from test_qmt_isolated import main
    main(first_batch=True)
