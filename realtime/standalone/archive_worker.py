"""The old SQLite archive worker is disabled before launching any process."""
from realtime.async_storage.legacy_boundary import RetiredStorage


class ArchiveWorker:
    def __init__(self,*args,**kwargs):
        raise RetiredStorage('legacy archive worker retired; use async_storage.ProcessArchive')


def main():
    raise RetiredStorage('legacy archive worker retired; use realtime.async_storage.worker with its owned bounded pipe')


if __name__=='__main__':main()
