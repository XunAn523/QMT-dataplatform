from dataclasses import replace

from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.tests.runtime.test_l1_minute_commit import bar


def test_exact_partial_missing_and_pending_children_survive_as_failure_evidence():
    class Backend:
        def read_versions(self, *args):
            raise AssertionError('diagnostic must not synchronously query ClickHouse')
    history = CachedCommittedHistory(Backend(), session_id='s1')
    try:
        for i in range(1,15):
            if i == 3: continue
            child = replace(bar(i,committed=False),quality='PARTIAL' if i == 1 else 'COMPLETE')
            history.confirm(child,session_id='s1',written_at=1)
        history.invalidate(bar(4,committed=False))
        detail=history.failure_evidence(period=15,current=bar(15,committed=False))
        assert detail['expected_children']==14
        problems={row['label_ns']:row for row in detail['unusable_children']}
        assert problems[bar(1,committed=False).label_ns]['reason']=='HISTORY_PARTIAL'
        assert problems[bar(3,committed=False).label_ns]['reason']=='HISTORY_CACHE_NOT_READY'
        assert problems[bar(4,committed=False).label_ns]['reason']=='HISTORY_WRITE_PENDING'
        assert problems[bar(1,committed=False).label_ns]['content_sha256']
        assert history.metrics()['fetch_completed']==0
    finally:
        history.close()
