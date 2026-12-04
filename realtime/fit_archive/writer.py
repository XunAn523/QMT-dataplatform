"""Compatibility name for the retired archive writer; use ProcessArchive."""
class AsyncJournal:
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('AsyncJournal',*args,**kwargs)
