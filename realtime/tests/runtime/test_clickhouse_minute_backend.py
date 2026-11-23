from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
import json
import urllib.parse

import pytest

from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseMinuteBackend, ClickHouseBackendError
from realtime.intraday_quote_bars.l1_minute_commit import MinuteCommitter
from realtime.tests.runtime.test_l1_minute_commit import FakeFence, bar


def test_http_backend_uses_parameters_and_keeps_credentials_out_of_url():
    state = {'rows': [], 'requests': []}
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            length = int(self.headers['Content-Length'])
            body = self.rfile.read(length).decode()
            state['requests'].append((self.path, self.headers.get('X-ClickHouse-User'),
                                      self.headers.get('X-ClickHouse-Key')))
            parsed = urllib.parse.urlparse(self.path)
            parameters = urllib.parse.parse_qs(parsed.query)
            if body.startswith('SELECT DISTINCT'):
                found = []
                for row in state['rows']:
                    if all(str(row[name]) == parameters['param_' + name][0]
                           for name in ('trading_date', 'symbol', 'period_minutes', 'label_ns',
                                        'source_session_id', 'generation', 'revision')):
                        found.append({k: v for k, v in row.items() if k != 'written_at_utc_ns'})
                content = ''.join(json.dumps(item) + '\n' for item in found[:3])
            else:
                assert body.startswith('INSERT INTO data_platform_realtime.l1_bars FORMAT JSONEachRow\n')
                state['rows'].append(json.loads(body.split('\n', 1)[1]))
                content = ''
            data = content.encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        backend = ClickHouseMinuteBackend(endpoint=f'http://127.0.0.1:{server.server_port}',
            database='data_platform_realtime', credentials=lambda: ('test-user', 'test-secret'), timeout_seconds=2)
        result = MinuteCommitter(backend, fence=FakeFence()).write(bar(1, committed=False), session_id='s1', written_at_utc_ns=1)
        assert result == 'CONFIRMED' and len(state['rows']) == 1
        assert all('test-secret' not in path and 'test-user' not in path for path, _, _ in state['requests'])
        assert all(user == 'test-user' and password == 'test-secret' for _, user, password in state['requests'])
    finally:
        server.shutdown()
        server.server_close()
        thread.join(2)


@pytest.mark.parametrize('endpoint', ['http://example.com:8123', 'http://user:pw@127.0.0.1:8123',
                                      'http://127.0.0.1:8123/?password=x'])
def test_backend_refuses_remote_or_credential_bearing_endpoint(endpoint):
    with pytest.raises(ClickHouseBackendError):
        ClickHouseMinuteBackend(endpoint=endpoint, database='data_platform_realtime',
                                credentials=lambda: ('u', 'p'), timeout_seconds=1)


def test_backend_does_not_follow_redirects_with_credentials():
    seen = []
    class Sink(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_GET(self):
            seen.append(self.headers.get('X-ClickHouse-Key'))
            self.send_response(200)
            self.end_headers()
    sink = ThreadingHTTPServer(('127.0.0.1', 0), Sink)
    class Redirect(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            self.send_response(302)
            self.send_header('Location', f'http://127.0.0.1:{sink.server_port}/')
            self.end_headers()
    redirect = ThreadingHTTPServer(('127.0.0.1', 0), Redirect)
    threads = [Thread(target=server.serve_forever, daemon=True) for server in (sink, redirect)]
    for thread in threads: thread.start()
    try:
        backend = ClickHouseMinuteBackend(endpoint=f'http://127.0.0.1:{redirect.server_port}',
            database='data_platform_realtime', credentials=lambda: ('user', 'secret'), timeout_seconds=1)
        with pytest.raises(ClickHouseBackendError):
            backend.read_hashes({'trading_date': '2026-10-30', 'symbol': '600900.SH',
                'period_minutes': 1, 'label_ns': 1, 'source_session_id': 's1', 'generation': 1, 'revision': 1})
        assert not seen
    finally:
        for server in (redirect, sink):
            server.shutdown()
            server.server_close()
        for thread in threads: thread.join(2)


def test_readback_rejects_stored_payload_inconsistent_with_its_hash():
    from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
    row = make_minute_row(bar(1, committed=False), session_id='s1', written_at_utc_ns=1)
    row['close'] = '999'
    class Corrupt(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = json.dumps({k: v for k, v in row.items() if k != 'written_at_utc_ns'}).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Corrupt)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        backend = ClickHouseMinuteBackend(endpoint=f'http://127.0.0.1:{server.server_port}',
            database='data_platform_realtime', credentials=lambda: ('u', 'p'), timeout_seconds=1)
        assert MinuteCommitter(backend, fence=FakeFence()).write(bar(1, committed=False), session_id='s1', written_at_utc_ns=2) == 'UNCERTAIN'
    finally:
        server.shutdown()
        server.server_close()
        thread.join(2)


def test_history_query_uses_bounded_labels_and_revalidates_each_row():
    from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
    row = make_minute_row(bar(1, committed=False), session_id='s1', written_at_utc_ns=1)
    class Stub(ClickHouseMinuteBackend):
        def _query(self, sql, parameters=None):
            self.sql, self.parameters = sql, parameters
            return json.dumps({k: v for k, v in row.items() if k != 'written_at_utc_ns'})
    backend = Stub(endpoint='http://127.0.0.1:8123', database='data_platform_realtime',
                   credentials=lambda: ('u', 'p'), timeout_seconds=1)
    key = {name: row[name] for name in ('trading_date', 'symbol', 'source_session_id', 'generation')}
    result = backend.read_versions(key, (row['label_ns'],))
    assert len(result) == 1 and result[0]['content_sha256'] == row['content_sha256']
    assert 'LIMIT 3 BY label_ns' in backend.sql
    assert backend.parameters['param_labels'] == f"[{row['label_ns']}]"
    row['close'] = '999'
    with pytest.raises(ClickHouseBackendError):
        backend.read_versions(key, (row['label_ns'],))
