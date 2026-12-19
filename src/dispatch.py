"""Per-lane admission and routing on the runner's event loop."""

import asyncio
import time
from collections import Counter, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass


@dataclass(eq=False)
class Ticket:
    order: int
    start: float
    wake: asyncio.Event
    pod: str | None = None
    url: str | None = None
    assigned: float | None = None
    slot: int | None = None
    error: str | None = None
    submitted: bool = False


class Dispatcher:
    """One ledger includes the shared queue, reservations and unfinished streams."""

    def __init__(self, admission, routing):
        if admission not in ("dynamic", "fixed") or routing not in ("local", "fifo"):
            raise ValueError("Unknown dispatch configuration")
        self.admission, self.routing = admission, routing
        self.pods = {}
        self.waiting = deque()
        self.busy = Counter()
        self.arrivals = self.assignments = 0
        self.first_use = {}
        self.timely_ends = deque()

    @property
    def outstanding(self):
        return len(self.waiting) + self.busy.total()

    @property
    def limit(self):
        return 68 if self.admission == "fixed" else 64 + 4 * len(self.pods)

    def update(self, pods):
        self.pods = dict(pods)
        self._pump()

    def _pump(self):
        # No await between head selection, capacity reservation and notification.
        while self.waiting and self.pods:
            pod = min(self.pods, key=lambda name: self.busy[name])
            if self.routing == "fifo" and self.busy[pod] >= 4:
                return
            ticket = self.waiting.popleft()
            ticket.pod, ticket.url = pod, self.pods[pod]
            ticket.assigned = time.monotonic()
            self.first_use.setdefault(pod, ticket.assigned)
            ticket.slot = self.assignments
            self.assignments += 1
            self.busy[pod] += 1
            ticket.wake.set()

    def snapshot(self):
        age = time.monotonic() - self.waiting[0].start if self.waiting else 0
        return {
            "outstanding": self.outstanding,
            "ingress": len(self.waiting),
            "oldest_s": age,
            "budget": self.limit,
            "reserved": dict(+self.busy),
        }

    def goodput(self, now, window):
        if window <= 0:
            raise ValueError("Goodput window must be positive")
        while self.timely_ends and self.timely_ends[0] <= now - window:
            self.timely_ends.popleft()
        return len(self.timely_ends) / window

    @asynccontextmanager
    async def route(self, ticket):
        if ticket.submitted:
            raise ValueError("A ticket can only enter the dispatcher once")
        ticket.submitted = True
        if not self.pods:
            ticket.error = "no_ready"
        elif self.outstanding >= self.limit:
            ticket.error = "queue_full"
        if ticket.error:
            yield ticket
            return
        self.waiting.append(ticket)
        try:
            self._pump()
            await ticket.wake.wait()
            yield ticket
        finally:
            if ticket.pod is None:
                self.waiting.remove(ticket)
            else:
                self.busy[ticket.pod] -= 1
                if not self.busy[ticket.pod]:
                    del self.busy[ticket.pod]
            self._pump()

    def arrive(self):
        self.arrivals += 1
        return Ticket(self.arrivals, time.monotonic(), asyncio.Event())
