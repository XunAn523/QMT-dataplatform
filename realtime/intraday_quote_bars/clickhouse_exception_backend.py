"""Bounded readback and insertion for the dedicated L1 exception table."""
from hashlib import sha256
import json
import re

from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError, ClickHouseMinuteBackend


_FIELDS = frozenset({'incident_id', 'trading_date', 'recorded_at_utc_ns', 'incident_state',
    'symbol', 'code', 'details', 'reviewed', 'reviewer', 'reviewed_at_utc_ns', 'content_sha256'})
_KEYS = {'trading_date': 'Date', 'incident_id': 'String', 'incident_state': 'String'}


def _validate_key(key):
    if (not isinstance(key, dict) or set(key) != set(_KEYS)
            or not isinstance(key['trading_date'], str)
            or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', key['trading_date'])
            or not isinstance(key['incident_id'], str) or not re.fullmatch(r'[0-9a-f]{64}', key['incident_id'])
            or key['incident_state'] not in {'PLANNED', 'APPLIED'}):
        raise ClickHouseBackendError('invalid exception key')


def _validate_row(row):
    if not isinstance(row, dict) or set(row) != _FIELDS:
        raise ClickHouseBackendError('invalid exception row')
    _validate_key({name: row[name] for name in _KEYS})
    if (not isinstance(row['symbol'], str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', row['symbol'])
            or not isinstance(row['code'], str) or not 0 < len(row['code']) <= 64
            or not isinstance(row['details'], str) or len(row['details'].encode()) > 8192
            or type(row['recorded_at_utc_ns']) is not int or not 0 < row['recorded_at_utc_ns'] < 2**64
            or type(row['reviewed']) is not int or row['reviewed'] not in (0, 1)
            or not isinstance(row['reviewer'], str) or len(row['reviewer']) > 128
            or (row['reviewed_at_utc_ns'] is not None and
                (type(row['reviewed_at_utc_ns']) is not int or not 0 < row['reviewed_at_utc_ns'] < 2**64))):
        raise ClickHouseBackendError('invalid exception content')
    content = {name: value for name, value in row.items() if name != 'content_sha256'}
    encoded = json.dumps(content, sort_keys=True, separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode()
    if not isinstance(row['content_sha256'], str) or sha256(encoded).hexdigest() != row['content_sha256']:
        raise ClickHouseBackendError('exception content checksum mismatch')


class ClickHouseL1ExceptionBackend(ClickHouseMinuteBackend):
    def read_hashes(self, key):
        _validate_key(key)
        columns = sorted(_FIELDS)
        where = ' AND '.join(f'{name} = {{{name}:{kind}}}' for name, kind in _KEYS.items())
        sql = f"SELECT DISTINCT {', '.join(columns)} FROM {self._database}.l1_exceptions FINAL WHERE {where} LIMIT 3 FORMAT JSONEachRow"
        body = self._query(sql, {f'param_{name}': str(value) for name, value in key.items()})
        try:
            rows = [json.loads(line) for line in body.splitlines() if line]
            if len(rows) > 2:
                raise ValueError('too many exception variants')
            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError('invalid exception result')
                for name in ('recorded_at_utc_ns', 'reviewed', 'reviewed_at_utc_ns'):
                    if isinstance(row.get(name), str) and re.fullmatch(r'[0-9]+', row[name]):
                        row[name] = int(row[name])
                _validate_row(row)
                if {name: row[name] for name in _KEYS} != key:
                    raise ValueError('exception identity mismatch')
            return tuple(row['content_sha256'] for row in rows)
        except (TypeError, ValueError, ClickHouseBackendError):
            raise ClickHouseBackendError('invalid ClickHouse exception readback') from None

    def insert_exception(self, row):
        _validate_row(row)
        document = json.dumps(row, separators=(',', ':'), ensure_ascii=True, allow_nan=False)
        if len(document.encode()) > 16_384:
            raise ClickHouseBackendError('exception row exceeds bound')
        self._query(f'INSERT INTO {self._database}.l1_exceptions FORMAT JSONEachRow\n{document}')
        return True
