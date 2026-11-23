"""Out-of-band timings; never included in source bundles or delivery hashes."""
from contextlib import contextmanager
import time


class Timings:
    def __init__(self):
        self.seconds = {}
        self.calls = {}

    @contextmanager
    def measure(self, name):
        start = time.perf_counter()
        try: yield
        finally:
            self.seconds[name] = self.seconds.get(name, 0) + time.perf_counter()-start
            self.calls[name] = self.calls.get(name, 0) + 1

    def call(self, name, function, *args, **kwargs):
        with self.measure(name): return function(*args, **kwargs)

    def snapshot(self):
        return {name: dict(seconds=round(value, 6), calls=self.calls[name])
                for name, value in sorted(self.seconds.items())}


class TimedAPI:
    def __init__(self, api, timings): self.api, self.timings = api, timings

    def download_history_data(self, code, period, *args, **kwargs):
        return self.timings.call('download_'+period, self.api.download_history_data, code, period, *args, **kwargs)

    def get_market_data_ex(self, *args, **kwargs):
        return self.timings.call('query_'+kwargs['period'], self.api.get_market_data_ex, *args, **kwargs)


class TimedSFTP:
    def __init__(self, client, timings): self.client, self.timings = client, timings

    def __getattr__(self, name):
        original = getattr(self.client, name)
        if not callable(original): return original
        def invoke(*args, **kwargs):
            result = self.timings.call('sftp_'+name, original, *args, **kwargs)
            if name in ('open', 'file'): return TimedFile(result, self.timings)
            return result
        return invoke


class TimedFile:
    def __init__(self, stream, timings): self.stream, self.timings = stream, timings
    def __enter__(self): return self
    def __exit__(self, *args): return self.timings.call('sftp_close', self.stream.__exit__, *args)
    def __getattr__(self, name):
        original = getattr(self.stream, name)
        if not callable(original): return original
        return lambda *args, **kwargs: self.timings.call('sftp_'+name, original, *args, **kwargs)
