from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import threading
import unittest
import urllib.error
import urllib.request
import urllib.parse

from historical.hikyuu.ingest.daily_http_transport import DailyHTTPTransport
from historical.hikyuu.ingest import run_daily_market_delivery  # migration import path
from import_first_minute_day import MinuteDB


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers['Content-Length']))
        self.server.calls.append((self.client_address, body, self.headers.get('X-ClickHouse-Key'), self.path))
        if (body == b'uncertain-write' or body == b'SELECT always_disconnect'
                or (body == b'SELECT disconnect_once' and len(self.server.calls) == 1)):
            self.connection.shutdown(socket.SHUT_RDWR)
            self.connection.close()
            self.close_connection = True
            return
        code = 500 if body == b'error' else 200
        self.send_response(code)
        self.send_header('Content-Length', '3')
        if body == b'close':
            self.send_header('Connection', 'close')
            self.close_connection = True
        self.end_headers()
        self.wfile.write(b'{}\n')
        self.wfile.flush()


class TransportTests(unittest.TestCase):
    def test_explicit_readonly_query_reconnects_once(self):
        request = urllib.request.Request(self.url+'?readonly=1', data=b'SELECT disconnect_once')
        with self.transport.open(request) as response:
            self.assertEqual(response.read(), b'{}\n')
        self.assertEqual(len(self.server.calls), 2)
        self.assertEqual(self.transport.connections, 2)

    def test_readonly_retry_is_bounded(self):
        request = urllib.request.Request(self.url+'?readonly=1', data=b'SELECT always_disconnect')
        with self.assertRaises(Exception): self.transport.open(request)
        self.assertEqual(len(self.server.calls), 2)

    def test_select_without_readonly_is_not_retried(self):
        with self.assertRaises(Exception): self.send(b'SELECT always_disconnect')
        self.assertEqual(len(self.server.calls), 1)

    def test_idle_connection_is_closed_before_next_request(self):
        self.send(b'first')
        self.transport.last_used -= 2
        self.send(b'next')
        self.assertEqual(self.transport.connections, 2)

    def setUp(self):
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.calls = []
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = 'http://127.0.0.1:%s/' % self.server.server_port
        self.transport = DailyHTTPTransport()

    def tearDown(self):
        self.transport.close()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def send(self, body):
        request = urllib.request.Request(self.url, data=body, headers={'X-ClickHouse-Key': 'test-secret'})
        with self.transport.open(request) as response:
            return response.read()

    def test_many_queries_reuse_one_connection_and_preserve_body_and_auth(self):
        for i in range(12):
            self.assertEqual(self.send(('SELECT '+str(i)).encode()), b'{}\n')
        self.assertEqual(len({call[0] for call in self.server.calls}), 1)
        self.assertEqual(self.transport.connections, 1)
        self.assertEqual(self.transport.requests, 12)
        self.assertTrue(all(call[2] == 'test-secret' for call in self.server.calls))

    def test_server_close_allows_next_independent_request(self):
        self.send(b'close')
        self.send(b'next')
        self.assertEqual(self.transport.connections, 2)

    def test_uncertain_write_is_never_retried(self):
        with self.assertRaises(Exception):
            self.send(b'uncertain-write')
        self.assertEqual([row[1] for row in self.server.calls], [b'uncertain-write'])
        self.assertIsNone(self.transport.connection)
        self.send(b'next')
        self.assertEqual(self.transport.connections, 2)

    def test_http_error_is_preserved_and_not_retried(self):
        with self.assertRaises(urllib.error.HTTPError) as raised:
            self.send(b'error')
        self.assertEqual(raised.exception.code, 500)
        self.assertEqual(raised.exception.read(), b'{}\n')
        self.assertEqual(len(self.server.calls), 1)

    def test_remote_endpoint_is_rejected(self):
        with self.assertRaises(ValueError):
            self.transport.open(urllib.request.Request('http://example.com/', data=b'SELECT 1'))
        self.assertEqual(self.transport.requests, 0)

    def test_database_keeps_readonly_limits_and_write_query_identity(self):
        db = MinuteDB(dict(url=self.url, usr='test', pwd='test-secret'))
        db.transport = self.transport.open
        self.assertEqual(db.rows('SELECT 1'), [{}])
        db.request('INSERT INTO hku_data.day_k VALUES (1)', write=True, query_id='test-write')
        first, second = self.server.calls
        read_settings = urllib.parse.parse_qs(urllib.parse.urlsplit(first[3]).query)
        write_settings = urllib.parse.parse_qs(urllib.parse.urlsplit(second[3]).query)
        self.assertEqual(first[1], b'SELECT 1 FORMAT JSONEachRow')
        self.assertEqual(read_settings['readonly'], ['1'])
        self.assertEqual(read_settings['max_rows_to_read'], ['10000000'])
        self.assertEqual(write_settings['query_id'], ['test-write'])
        self.assertEqual(write_settings['async_insert'], ['0'])
        self.assertEqual(self.transport.connections, 1)


if __name__ == '__main__':
    unittest.main()
