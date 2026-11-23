"""Fit-bracketing per-thread switches; counters are evidence, not scheduler causation."""
class ThreadSwitchObservation:
    def __init__(self,reader=None):
        if reader is None:
            try:
                import resource
                scope=resource.RUSAGE_THREAD
                def reader():
                    value=resource.getrusage(scope)
                    return value.ru_nvcsw,value.ru_nivcsw
            except (ImportError,AttributeError):reader=None
        self.reader=reader

    def sample(self):
        if self.reader is None:return None
        try:return self.reader()
        except OSError:return None

    @staticmethod
    def delta(before,after):
        valid=(before is not None and after is not None and all(b>=a for a,b in zip(before,after)))
        return dict(valid=valid,voluntary_context_switches=after[0]-before[0] if valid else None,
            involuntary_context_switches=after[1]-before[1] if valid else None,cause='UNVERIFIED',
            interval='brackets_fit_and_counter_read_overhead; original_latency_edges_unchanged')
