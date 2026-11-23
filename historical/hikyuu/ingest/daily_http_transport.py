"""Local HTTP reuse; retry a disconnected SELECT once, never retry writes."""
import http.client
import io
import time
import urllib.error
import urllib.parse


class DailyHTTPTransport:
    def __init__(self):
        self.connection = None
        self.origin = None
        self.requests = 0
        self.connections = 0
        self.seconds = 0.0
        self.last_used = None

    def close(self):
        if self.connection is not None:
            self.connection.close()
        self.connection = None

    def snapshot(self):
        return dict(requests=self.requests, connections=self.connections, seconds=self.seconds)

    def open(self, request, timeout=900):
        url = urllib.parse.urlsplit(request.full_url)
        settings = urllib.parse.parse_qs(url.query)
        readonly = (settings.get('readonly') == ['1']
                    and isinstance(request.data, bytes) and request.data.startswith(b'SELECT '))
        for attempt in range(2 if readonly else 1):
            try:
                return self._once(request, timeout)
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
                if not readonly or attempt == 1:
                    raise

    def _once(self, request, timeout):
        url = urllib.parse.urlsplit(request.full_url)
        if (url.scheme not in ('http', 'https') or url.hostname not in ('localhost', '127.0.0.1', '::1')
                or url.username or url.password or url.fragment):
            raise ValueError('Expected local ClickHouse endpoint')
        origin = (url.scheme, url.hostname, url.port)
        started = time.monotonic()
        self.requests += 1
        try:
            # Xuntou deliveries can arrive slower than ClickHouse's keepalive
            # lifetime. Do not start a new operation on an idle old socket.
            if self.last_used is not None and started - self.last_used >= 1:
                self.close()
            if self.connection is None or self.origin != origin:
                self.close()
                cls = http.client.HTTPSConnection if url.scheme == 'https' else http.client.HTTPConnection
                self.connection = cls(url.hostname, url.port, timeout=timeout)
                self.origin = origin
            if self.connection.sock is None:
                self.connections += 1
            self.connection.timeout = timeout
            if self.connection.sock is not None:
                self.connection.sock.settimeout(timeout)
            path = urllib.parse.urlunsplit(('', '', url.path or '/', url.query, ''))
            self.connection.request(request.get_method(), path, body=request.data,
                                    headers=dict(request.header_items()))
            response = self.connection.getresponse()
            payload = response.read()
            status, reason, headers = response.status, response.reason, response.headers
            if response.will_close:
                self.close()
            if not 200 <= status < 300:
                raise urllib.error.HTTPError(request.full_url, status, reason, headers, io.BytesIO(payload))
            return io.BytesIO(payload)
        except Exception:
            # Includes a disconnect after the server applied a write. Propagate;
            # the durable attempt journal controls reconciliation, never resend.
            self.close()
            raise
        finally:
            self.last_used = time.monotonic()
            self.seconds += time.monotonic() - started
