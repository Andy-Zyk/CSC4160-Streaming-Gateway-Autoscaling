"""A bounded, observation-only extension to the confirmed policy."""

from dataclasses import dataclass
from math import ceil, isfinite

from src.policy import ConfirmedPolicy


@dataclass(frozen=True)
class Observation:
    oldest_s: float
    goodput: float
    arrivals: int
    # Ready identities and first assignment times on the runner's clock.
    first_use: dict[str, float | None]
    complete: bool = True


@dataclass
class Probe:
    before: Observation
    requested: float
    started: float | None = None
    arrivals: int = 0
    pod: str | None = None


class AgeAwarePolicy(ConfirmedPolicy):
    """Try one Pod under partial recovery and wait for two seconds of service."""

    window = 2.0
    age_limit = 0.35
    partial_limit = 0.22
    cooldown_s = 6.0

    def __init__(self, age=True, feedback=True, min_gain=0.0):
        super().__init__()
        if not isfinite(min_gain) or min_gain < 0:
            raise ValueError("min_gain must be a finite non-negative number")
        self.age = age
        self.feedback = feedback
        self.min_gain = min_gain
        self.old_ticks = 0
        self.probe = None
        self.cool_until = 0
        self.last_result = "none"

    def invalidate(self):
        self.old_ticks = 0
        if self.probe:
            self.last_result = "unknown"
            self.probe = None

    def _assess(self, now, obs, fresh_count, fresh_max):
        p = self.probe
        if p.started is None:
            new = [
                (when, pod)
                for pod, when in obs.first_use.items()
                if pod not in p.before.first_use and when is not None and when >= p.requested
            ]
            if new:
                _, p.pod = min(new)
                # Start at the first observation of actual use, never the scale request.
                p.started, p.arrivals = now, obs.arrivals
            elif now - p.requested >= 8:
                return "unknown"
        if p.started is None or now - p.started < self.window:
            return "pending"
        if p.pod not in obs.first_use or obs.arrivals <= p.arrivals or fresh_count < 3:
            return "unknown"
        if fresh_max >= self.partial_limit:
            return "unknown"
        return "gain" if obs.goodput > p.before.goodput + self.min_gain else "flat"

    def decide(
        self,
        now,
        ready,
        outstanding,
        upstream,
        gap,
        pressure,
        queue=0,
        throttled=False,
        *,
        fresh_count=0,
        fresh_max=0,
        observation,
    ):
        obs = observation
        if not obs.complete:
            self.invalidate()
            return ready, "missing"
        target, reason = super().decide(
            now,
            ready,
            outstanding,
            upstream,
            gap,
            pressure,
            queue,
            throttled,
            fresh_count=fresh_count,
            fresh_max=fresh_max,
        )
        if pressure or throttled or upstream < self.threshold or reason == "recovered":
            self.invalidate()
            if throttled and not pressure and target > ready:
                # Explicit rejection forbids even a timeout probe.
                return ready, "hold"
            return target, reason
        if outstanding <= ready * 3:
            self.invalidate()
            return target, reason
        if self.probe:
            self.last_result = self._assess(now, obs, fresh_count, fresh_max)
            if self.last_result == "pending":
                return ready, "measuring"
            self.probe = None
            self.old_ticks = 0
            if self.last_result == "gain":
                self.hold_since = None
                return min(4, ceil(outstanding / 3)), "probe-gain"
            self.cool_until = now + self.cooldown_s
            self.hold_since = now
            return ready, "probe-" + self.last_result
        if ready >= 4:
            return target, reason
        if now < self.cool_until:
            self.old_ticks = 0
            return ready, "cooldown"
        partial = fresh_count >= 3 and self.threshold <= fresh_max < self.partial_limit
        self.old_ticks = self.old_ticks + 1 if obs.oldest_s >= self.age_limit and partial else 0
        early = self.age and self.old_ticks >= 2 and now >= self.window
        if early or reason == "probe":
            self.old_ticks = 0
            self.hold_since = now
            if self.feedback:
                self.probe = Probe(obs, now)
                self.last_result = "pending"
            return ready + 1, "age-probe" if early else "probe"
        return target, reason
