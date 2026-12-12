"""Replica decisions use gateway observations only, never the workload schedule."""
from math import ceil


class Policy:
    def __init__(self, guard=True, threshold=.16):
        self.guard = guard
        self.threshold = threshold
        self.hold_since = None
        self.last_busy = 0

    def decide(self, now, ready, outstanding, upstream, gap, pressure,
               queue=0, throttled=False):
        target = min(4, max(1, ceil(outstanding / 3)))
        if target >= ready:
            self.last_busy = now
        if target < ready and now - self.last_busy < 8:
            return ready, 'stabilize'
        if target <= ready:
            self.hold_since = None
            return target, 'drain' if target < ready else 'steady'
        if not self.guard or pressure:
            self.hold_since = None
            return target, 'pressure' if pressure else 'concurrency'
        if throttled or upstream >= self.threshold:
            if self.hold_since is None:
                self.hold_since = now
            if now - self.hold_since < 12:
                return ready, 'hold'
            self.hold_since = now
            return ready + 1, 'probe'
        self.hold_since = None
        if gap >= .12:
            return ready + 1, 'probe'
        return target, 'queue' if queue >= .05 else 'concurrency'
