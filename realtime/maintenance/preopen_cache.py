"""Preopen cleanup is owned by the joined asynchronous L1 storage port."""


def clear_lane_cache(owner,now_ns,*,writers_joined,clock=None,ports=None):
    owner.guard()
    if writers_joined is not True:raise ValueError('joined writers required')
    if ports is None:
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('clear_lane_cache',owner,now_ns,writers_joined=writers_joined,clock=clock)
    if owner.lane!='l1':raise ValueError('native L1 maintenance owner required')
    return ports.clear_preopen(now_ns)
