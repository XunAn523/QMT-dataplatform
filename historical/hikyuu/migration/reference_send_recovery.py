"""Confirm a failed reference send using its exact ClickHouse query and rows."""
import re
import time


def confirm(db, table, columns, rows, query_id, started_at, *, sleep=time.sleep):
    keys = {'stkweight': 'date', 'stkfinance': 'updated_date'}
    if (table not in keys or not isinstance(query_id, str)
            or not re.fullmatch(r'hikyuu-daily-(?:weight|finance)-(?:insert|update)-[a-z0-9-]+', query_id)
            or type(started_at) is not int or started_at <= 0
            or not isinstance(rows, list) or not rows or len(rows) > 100000
            or not isinstance(columns, list) or not columns
            or any(not isinstance(c, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', c) for c in columns)):
        raise ValueError('Invalid reference send recovery identity')
    keys_seen = set()
    for row in rows:
        market, code, day = row['market'], row['code'], row[keys[table]]
        if (market not in ('SH', 'SZ', 'BJ') or not isinstance(code, str)
                or not re.fullmatch(r'[0-9]{6}', code) or type(day) is not int
                or not 19000101 <= day <= 20991231 or set(row) != set(columns)):
            raise ValueError('Invalid reference send recovery row')
        identity = (market, code, day)
        if identity in keys_seen:
            raise ValueError('Duplicate reference send recovery row')
        keys_seen.add(identity)
    lower = max(0, started_at - 300)
    query = ("SELECT count() AS n FROM system.query_log WHERE query_id='" + query_id
             + "' AND type='QueryFinish' AND event_date >= toDate(toDateTime(" + str(lower)
             + ')) AND event_time >= toDateTime(' + str(lower) + ')')
    for delay in (0, 1, 3, 5):
        if delay: sleep(delay)
        result = db.rows(query)
        if len(result) != 1 or type(result[0].get('n')) is not int:
            raise ValueError('Invalid query-log evidence')
        if result[0]['n'] == 1:
            break
        if result[0]['n'] > 1:
            raise ValueError('Ambiguous query-log evidence')
    else:
        return False
    keyname = keys[table]
    # QueryFinish proves no send with this id remains in flight. Query each
    # exact key in bounded groups and reject missing, changed or duplicate rows.
    for start in range(0, len(rows), 100):
        batch = rows[start:start+100]
        predicates = ["(market='"+r['market']+"' AND code='"+r['code']+"' AND "+keyname+'='+str(r[keyname])+')'
                      for r in batch]
        sql = ('SELECT '+','.join(columns)+' FROM hku_base.'+table+' WHERE '
               + ' OR '.join(predicates) + ' LIMIT ' + str(len(batch)+1))
        found = db.rows(sql)
        identity = lambda r:(r['market'],r['code'],r[keyname])
        if len(found) != len(batch) or sorted(found, key=identity) != sorted(batch, key=identity):
            return False
    return True
