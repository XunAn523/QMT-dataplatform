"""Bounded local ClickHouse HTTP adapter for the dedicated L1 minute table.

This adapter issues no DDL or cleanup. Credentials come from a caller-owned
provider and are sent only as headers to a loopback endpoint. The deployment
must enforce one fenced writer and use an independently owned realtime table.
"""
from hashlib import sha256
from decimal import Decimal, InvalidOperation
import json
import math
import re
from urllib.parse import urlencode, urlsplit
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from realtime.intraday_quote_bars.clickhouse_schema import validate_database
from realtime.intraday_quote_bars.l1_minute_commit import MinuteWriteError, _number


class ClickHouseBackendError(RuntimeError):
    def __init__(self, message, *, kind='request_failed', http_status=None, clickhouse_code=None):
        super().__init__(message)
        self.kind=kind if kind in {'request_failed','transport','timeout','http'} else 'request_failed'
        self.http_status=http_status if type(http_status) is int and 100<=http_status<=599 else None
        self.clickhouse_code=clickhouse_code if type(clickhouse_code) is int and 0<=clickhouse_code<=65535 else None

    def safe_details(self):
        return dict(kind=self.kind,**({'http_status':self.http_status} if self.http_status is not None else {}),
            **({'clickhouse_code':self.clickhouse_code} if self.clickhouse_code is not None else {}))

    @property
    def retryable(self):
        # Authentication, schema and permission errors must not be retried as
        # boot warmup. Unknown HTTP errors also fail closed.
        return self.kind in {'transport','timeout'} or (self.kind=='http'
            and self.clickhouse_code is None and self.http_status in {429,502,503,504})


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


_KEY_TYPES = {
    'trading_date': 'Date', 'symbol': 'String', 'period_minutes': 'UInt16',
    'label_ns': 'UInt64', 'source_session_id': 'String', 'generation': 'UInt64', 'revision': 'UInt64',
}
_ROW_FIELDS = frozenset(_KEY_TYPES) | frozenset({
    'market', 'code', 'open', 'high', 'low', 'close', 'amount', 'volume', 'quality',
    'unit_contract', 'source', 'quality_scope', 'child_labels', 'child_revisions',
    'content_sha256', 'written_at_utc_ns',
})


def _validate_key(key):
    if not isinstance(key, dict) or set(key) != set(_KEY_TYPES):
        raise ClickHouseBackendError('invalid minute key')
    if (not isinstance(key['trading_date'], str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', key['trading_date'])
            or not isinstance(key['symbol'], str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', key['symbol'])
            or not isinstance(key['source_session_id'], str) or not 0 < len(key['source_session_id']) <= 128
            or any(type(key[k]) is not int or not 0 < key[k] < 2**64
                   for k in ('label_ns', 'generation', 'revision'))
            or type(key['period_minutes']) is not int or key['period_minutes'] != 1):
        raise ClickHouseBackendError('invalid minute identity')


class ClickHouseMinuteBackend:
    RESPONSE_LIMIT = 65_536
    def __init__(self, *, endpoint: str, database: str, credentials, timeout_seconds: float):
        validate_database(database)
        if not isinstance(endpoint, str):
            raise ClickHouseBackendError('invalid local endpoint')
        try:
            parsed = urlsplit(endpoint)
            port = parsed.port
        except ValueError as exc:
            raise ClickHouseBackendError('invalid local endpoint') from exc
        if (parsed.scheme != 'http' or parsed.hostname not in {'127.0.0.1', '::1'}
                or port is None or parsed.username is not None or parsed.password is not None
                or parsed.path not in ('', '/') or parsed.query or parsed.fragment):
            raise ClickHouseBackendError('ClickHouse endpoint must be credential-free loopback HTTP')
        if (not callable(credentials) or isinstance(timeout_seconds, bool)
                or not isinstance(timeout_seconds, (int, float)) or not math.isfinite(timeout_seconds)
                or not 0 < timeout_seconds <= 30):
            raise ClickHouseBackendError('invalid backend bounds')
        self._endpoint, self._database = endpoint.rstrip('/') + '/', database
        self._credentials, self._timeout = credentials, timeout_seconds
        self._opener = build_opener(ProxyHandler({}), _NoRedirect())

    def _query(self, sql, parameters=None):
        try:
            user, password = self._credentials()
            if (not isinstance(user, str) or not user or not isinstance(password, str) or not password
                    or any(c in user or c in password for c in ('\r', '\n'))):
                raise ClickHouseBackendError('invalid credential provider')
            url = self._endpoint + ('?' + urlencode(parameters) if parameters else '')
            request = Request(url, data=sql.encode('utf8'),
                              headers={'X-ClickHouse-User': user, 'X-ClickHouse-Key': password}, method='POST')
            with self._opener.open(request, timeout=self._timeout) as response:
                if response.status != 200:
                    raise ClickHouseBackendError('ClickHouse request rejected')
                body = response.read(self.RESPONSE_LIMIT + 1)
            if len(body) > self.RESPONSE_LIMIT:
                raise ClickHouseBackendError('ClickHouse response exceeds bound')
            return body.decode('utf8')
        except ClickHouseBackendError:
            raise
        except HTTPError as error:
            code=error.headers.get('X-ClickHouse-Exception-Code','') if error.headers else ''
            code=int(code) if re.fullmatch(r'[0-9]{1,5}',code) else None
            raise ClickHouseBackendError('ClickHouse request failed',kind='http',
                http_status=error.code,clickhouse_code=code) from None
        except (TimeoutError,URLError,OSError) as error:
            kind='timeout' if isinstance(error,TimeoutError) or isinstance(getattr(error,'reason',None),TimeoutError) else 'transport'
            raise ClickHouseBackendError('ClickHouse request failed',kind=kind) from None
        except Exception:
            # Avoid exposing request headers or provider error details.
            raise ClickHouseBackendError('ClickHouse request failed') from None

    def read_hashes(self, key):
        _validate_key(key)
        where = ' AND '.join(f'{name} = {{{name}:{kind}}}' for name, kind in _KEY_TYPES.items())
        columns = sorted(_ROW_FIELDS - {'written_at_utc_ns'})
        sql = f"SELECT DISTINCT {', '.join(columns)} FROM {self._database}.l1_bars FINAL WHERE {where} LIMIT 3 FORMAT JSONEachRow"
        body = self._query(sql, {f'param_{name}': str(value) for name, value in key.items()})
        rows = self._decode_rows(body, max_rows=2)
        if any({name: row[name] for name in _KEY_TYPES} != key for row in rows):
            raise ClickHouseBackendError('minute identity mismatch')
        return tuple(row['content_sha256'] for row in rows)

    def read_versions(self, key, labels):
        names = ('trading_date', 'symbol', 'source_session_id', 'generation')
        if not isinstance(key, dict) or set(key) != set(names):
            raise ClickHouseBackendError('invalid history key')
        if (not isinstance(labels, tuple) or not 1 <= len(labels) <= 60
                or any(type(x) is not int or not 0 < x < 2**64 for x in labels)
                or tuple(sorted(set(labels))) != labels):
            raise ClickHouseBackendError('invalid history labels')
        _validate_key({**key, 'period_minutes': 1, 'label_ns': labels[0], 'revision': 1})
        columns = sorted(_ROW_FIELDS - {'written_at_utc_ns'})
        sql = (f"SELECT DISTINCT {', '.join(columns)} FROM {self._database}.l1_bars FINAL "
               'WHERE trading_date = {trading_date:Date} AND symbol = {symbol:String} '
               'AND source_session_id = {source_session_id:String} AND generation = {generation:UInt64} '
               'AND period_minutes = 1 AND label_ns IN {labels:Array(UInt64)} '
               'ORDER BY label_ns ASC, revision DESC, content_sha256 ASC '
               'LIMIT 3 BY label_ns LIMIT 180 FORMAT JSONEachRow')
        parameters = {f'param_{name}': str(value) for name, value in key.items()}
        parameters['param_labels'] = '[' + ','.join(str(label) for label in labels) + ']'
        rows = self._decode_rows(self._query(sql, parameters), max_rows=3 * len(labels))
        counts = {}
        for row in rows:
            if (any(row[name] != value for name, value in key.items())
                    or row['period_minutes'] != 1 or row['label_ns'] not in labels):
                raise ClickHouseBackendError('history identity mismatch')
            counts[row['label_ns']] = counts.get(row['label_ns'], 0) + 1
            if counts[row['label_ns']] > 3:
                raise ClickHouseBackendError('history versions exceed bound')
        return tuple(rows)

    def read_day_versions(self, *, day, symbol, labels):
        """Bounded current-day recovery across explicitly retained source epochs."""
        if (not isinstance(labels, tuple) or not 1 <= len(labels) <= 60
                or tuple(sorted(set(labels))) != labels or any(type(value) is not int or value <= 0 for value in labels)):
            raise ClickHouseBackendError('invalid day recovery labels')
        _validate_key(dict(trading_date=day, symbol=symbol, source_session_id='recovery',
                          generation=1, period_minutes=1, label_ns=labels[0], revision=1))
        columns = sorted(_ROW_FIELDS - {'written_at_utc_ns'})
        sql = (f"SELECT DISTINCT {', '.join(columns)} FROM {self._database}.l1_bars FINAL "
               'WHERE trading_date={day:Date} AND symbol={symbol:String} AND period_minutes=1 '
               'AND label_ns IN {labels:Array(UInt64)} ORDER BY label_ns ASC,generation DESC,revision DESC,content_sha256 ASC '
               'LIMIT 3 BY label_ns LIMIT 180 FORMAT JSONEachRow')
        rows = self._decode_rows(self._query(sql, {'param_day': day, 'param_symbol': symbol,
            'param_labels': '[' + ','.join(str(value) for value in labels) + ']'}), max_rows=3 * len(labels))
        if any(row['trading_date'] != day or row['symbol'] != symbol or row['period_minutes'] != 1
               or row['label_ns'] not in labels for row in rows):
            raise ClickHouseBackendError('recovery identity mismatch')
        return tuple(rows)

    def _decode_rows(self, body, *, max_rows):
        columns = sorted(_ROW_FIELDS - {'written_at_utc_ns'})
        try:
            rows = [json.loads(line, parse_float=Decimal) for line in body.splitlines() if line]
            if len(rows) > max_rows:
                raise ValueError('too many conflicting rows')
            for row in rows:
                if not isinstance(row, dict) or set(row) != set(columns):
                    raise ValueError('invalid minute result')
                supplied = row.pop('content_sha256')
                for name in ('period_minutes', 'label_ns', 'generation', 'revision'):
                    value = row[name]
                    if isinstance(value, str) and re.fullmatch(r'[0-9]+', value):
                        value = int(value)
                    if type(value) is not int:
                        raise ValueError('invalid integer')
                    row[name] = value
                for name in ('open', 'high', 'low', 'close', 'amount', 'volume'):
                    value = row[name]
                    if value is None and name in {'amount', 'volume'}:
                        continue
                    if isinstance(value, str):
                        value = Decimal(value)
                    elif type(value) is int:
                        value = Decimal(value)
                    row[name] = _number(value, positive=name in {'open', 'high', 'low', 'close'})
                canonical = json.dumps(row, sort_keys=True, separators=(',', ':'),
                                       ensure_ascii=True, allow_nan=False).encode()
                if not isinstance(supplied, str) or sha256(canonical).hexdigest() != supplied:
                    raise ValueError('stored minute content hash mismatch')
                row['content_sha256'] = supplied
            return rows
        except (TypeError, ValueError, InvalidOperation, MinuteWriteError):
            raise ClickHouseBackendError('invalid ClickHouse minute readback') from None

    def insert_minute(self, row):
        if not isinstance(row, dict) or set(row) != _ROW_FIELDS:
            raise ClickHouseBackendError('invalid minute row')
        _validate_key({name: row[name] for name in _KEY_TYPES})
        content = {name: value for name, value in row.items() if name not in {'content_sha256', 'written_at_utc_ns'}}
        try:
            canonical = json.dumps(content, sort_keys=True, separators=(',', ':'), ensure_ascii=True,
                                   allow_nan=False).encode()
            if (sha256(canonical).hexdigest() != row['content_sha256']
                    or type(row['written_at_utc_ns']) is not int or not 0 < row['written_at_utc_ns'] < 2**64):
                raise ValueError('invalid row hash')
            document = json.dumps(row, separators=(',', ':'), ensure_ascii=True, allow_nan=False)
            if len(document.encode()) > 1_048_576:
                raise ValueError('row exceeds bound')
        except (TypeError, ValueError):
            raise ClickHouseBackendError('invalid minute row content') from None
        self._query(f'INSERT INTO {self._database}.l1_bars FORMAT JSONEachRow\n{document}')
        return True
