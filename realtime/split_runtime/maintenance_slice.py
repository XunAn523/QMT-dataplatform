"""Owner-local periodic key work; no stale payload graphs and no background reads."""
from collections import deque
import time


class MaintenanceSlice:
    def __init__(self,*,max_items=100,clock=time.monotonic_ns):
        self.max_items=max_items;self.clock=clock;self.pending=deque()
        self.deferred=self.processed=self.over_budget=0

    def arm(self,keys):
        if self.pending:self.deferred+=1;return False
        keys=tuple(keys)
        if len(keys)>self.max_items:raise ValueError('maintenance key budget')
        self.pending.extend(keys);return True

    def run(self,operation,*,limit=4,budget_ns=100_000):
        started=self.clock();done=0
        while self.pending and done<limit and self.clock()-started<budget_ns:
            operation(self.pending.popleft());done+=1
        self.processed+=done
        self.over_budget+=int(self.clock()-started>budget_ns)
        return done

    def clear(self):self.pending.clear()

    def metrics(self):
        return dict(pending=len(self.pending),processed=self.processed,deferred_rearms=self.deferred,
            over_budget_turns=self.over_budget,scope='at_most_4_keys_per_turn; 100us_between_operations; one_operation_may_overrun')
