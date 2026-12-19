import asyncio
import time
from contextlib import AsyncExitStack

import pytest
from aiohttp import ClientSession
from aiohttp.test_utils import TestServer

from src.dispatch import Dispatcher
from src.lab import stream, trace
from src.services import make_gateway, make_upstream


@pytest.mark.parametrize("budget,expected", [("fixed", 68), ("dynamic", 80)])
async def test_limits_are_per_lane_and_shrinking_does_not_evict(budget, expected):
    d = Dispatcher(budget, "local")
    d.update({str(i): str(i) for i in range(4)})
    async with AsyncExitStack() as stack:
        for _ in range(expected):
            t = await stack.enter_async_context(d.route(d.arrive()))
            assert t.pod is not None
        async with d.route(d.arrive()) as t:
            assert t.error == "queue_full"
        d.update({"0": "0"})
        assert d.outstanding == expected
        assert d.limit == 68
        async with d.route(d.arrive()) as t:
            assert t.error == "queue_full"
    assert not d.outstanding


async def test_fifo_new_pod_absorbs_oldest_work_and_preserves_existing_streams():
    d = Dispatcher("fixed", "fifo")
    d.update({"old": "url"})
    async with AsyncExitStack() as stack:
        for _ in range(4):
            await stack.enter_async_context(d.route(d.arrive()))
        queued = [d.arrive() for _ in range(6)]
        tasks = [asyncio.create_task(stack.enter_async_context(d.route(t))) for t in queued]
        await asyncio.sleep(0)
        tasks[1].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[1]
        assert d.snapshot()["ingress"] == 5
        d.update({"new": "url2"})
        await asyncio.sleep(0)
        assert [t.slot for t in queued] == [4, None, 5, 6, 7, None]
        assert d.busy == {"old": 4, "new": 4}
        assert d.outstanding == 9
        tasks[-1].cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert d.outstanding == 0


async def test_cancel_at_handoff_and_transport_error_release_exactly_once():
    d = Dispatcher("fixed", "fifo")
    async with d.route(d.arrive()) as ticket:
        assert ticket.error == "no_ready"
    d.update({"p": "http://test"})
    async with AsyncExitStack() as stack:
        for _ in range(4):
            await stack.enter_async_context(d.route(d.arrive()))

        async def pending():
            async with d.route(d.arrive()):
                pytest.fail("Cancelled waiter ran")

        task = asyncio.create_task(pending())
        await asyncio.sleep(0)
        d.update({"q": "new"})
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert "q" not in d.busy
        with pytest.raises(ConnectionError):
            async with d.route(d.arrive()) as t:
                assert t.pod == "q"
                raise ConnectionError
    assert d.outstanding == 0


def test_matched_scenarios_change_only_the_provider():
    assert trace("mixed", 4511) == trace("unrecovered", 4511)


async def test_duplicate_route_cannot_reserve_or_release_twice():
    dispatcher = Dispatcher("fixed", "fifo")
    dispatcher.update({"p": "url"})
    ticket = dispatcher.arrive()
    async with dispatcher.route(ticket):
        with pytest.raises(ValueError, match="only enter"):
            async with dispatcher.route(ticket):
                pytest.fail("duplicate callback")
        assert dispatcher.outstanding == 1
    with pytest.raises(ValueError, match="only enter"):
        async with dispatcher.route(ticket):
            pytest.fail("reused after completion")
    assert dispatcher.assignments == 1 and dispatcher.outstanding == 0


async def test_first_content_includes_ingress_wait():
    async with (
        TestServer(make_upstream(first_delay=0.01, gap=0.005)) as up,
        TestServer(make_gateway(str(up.make_url("/")))) as gw,
        ClientSession() as client,
    ):
        detail = {}
        r = await stream(
            client,
            str(gw.make_url("")).rstrip("/"),
            "check",
            started=time.monotonic() - 0.51,
            details=detail,
        )
        assert r["first_s"] >= 0.51 and r["duration_s"] >= r["first_s"]
        assert detail["chunks"] == list(range(5)) and detail["end_event"]
        assert detail["gateway_wait_s"] >= 0
        assert r["outcome"] == "success"


def test_goodput_rejects_non_positive_window():
    d = Dispatcher("fixed", "fifo")
    with pytest.raises(ValueError, match="positive"):
        d.goodput(1.0, 0)
    with pytest.raises(ValueError, match="positive"):
        d.goodput(1.0, -2.0)
