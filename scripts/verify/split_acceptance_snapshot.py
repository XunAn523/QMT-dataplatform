"""The old SQLite observer cannot attest a native/PG deployment."""


def collect(release):
    from realtime.async_storage.legacy_boundary import RetiredStorage
    raise RetiredStorage('legacy split observer retired; use runtime metrics, storage receipts and AS5 acceptance artifacts')
