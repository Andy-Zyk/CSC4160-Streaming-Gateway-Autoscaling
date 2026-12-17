"""Replica decisions use gateway observations only, never the workload schedule."""
from math import ceil


class Policy:
    hold_seconds = 12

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
            if now - self.hold_since < self.hold_seconds:
                return ready, 'hold'
            self.hold_since = now
            return ready + 1, 'probe'
        self.hold_since = None
        if gap >= .12:
            return ready + 1, 'probe'
        return target, 'queue' if queue >= .05 else 'concurrency'


class FastDecodePolicy(Policy):
    """Keep the longer hold but scale directly when only chunk gaps are slow."""
    hold_seconds = 24

    def decide(self, now, ready, outstanding, upstream, gap, pressure,
               queue=0, throttled=False):
        target, reason = super().decide(now, ready, outstanding, upstream, gap,
                                        pressure, queue, throttled)
        if reason == 'probe' and upstream < self.threshold and not throttled:
            return min(4, ceil(outstanding / 3)), 'decode'
        return target, reason


class AdaptivePolicy(FastDecodePolicy):
    """Respond to a sudden increase in backlog even when delay samples are stale."""

    def __init__(self):
        super().__init__()
        self.last_observation = None

    def decide(self, now, ready, outstanding, upstream, gap, pressure,
               queue=0, throttled=False):
        previous = self.last_observation
        self.last_observation = now, outstanding
        target, reason = super().decide(now, ready, outstanding, upstream, gap,
                                        pressure, queue, throttled)
        if reason == 'hold' and previous and not throttled:
            then, count = previous
            if outstanding - count >= 10 * (now - then):
                self.hold_since = None
                return min(4, ceil(outstanding / 3)), 'surge'
        return target, reason


class ConfirmedPolicy(FastDecodePolicy):
    """Release a stale upstream hold only on recent, consistently fast first chunks."""

    def decide(self, now, ready, outstanding, upstream, gap, pressure,
               queue=0, throttled=False, *, fresh_count=0, fresh_max=0):
        recovered = (upstream >= self.threshold and not throttled and not pressure
                     and fresh_count >= 3 and 0 < fresh_max < self.threshold)
        target, reason = super().decide(now, ready, outstanding,
                                        fresh_max if recovered else upstream,
                                        gap, pressure, queue, throttled)
        if recovered and target > ready:
            return target, 'recovered'
        return target, reason
