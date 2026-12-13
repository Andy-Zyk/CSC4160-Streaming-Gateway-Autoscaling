"""Loopback TCP delay and HTTP failure checks against the real SSE relay."""

import argparse
import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from statistics import median

from aiohttp import ClientSession, ClientTimeout, TCPConnector
from aiohttp.test_utils import TestServer

from src.lab import stream
from src.policy import ConfirmedPolicy
from src.services import make_gateway, make_upstream


@asynccontextmanager
async def delayed_link(port, delay):
    """Delay the response byte stream in one direction without pacing the chunks."""
    connections = set()

    async def relay(front, client):
        task = asyncio.current_task()
        connections.add(task)
        upstream = None
        try:
            source, upstream = await asyncio.open_connection("127.0.0.1", port)
            loop = asyncio.get_running_loop()
            pending = asyncio.Queue(maxsize=64)

            async def request():
                while block := await front.read(65536):
                    upstream.write(block)
                    await upstream.drain()
                upstream.write_eof()

            async def receive():
                while block := await source.read(65536):
                    await pending.put((loop.time() + delay, block))
                await pending.put(None)

            async def deliver():
                while event := await pending.get():
                    due, block = event
                    await asyncio.sleep(max(0, due - loop.time()))
                    client.write(block)
                    await client.drain()
                client.write_eof()

            async with asyncio.TaskGroup() as group:
                for coro in (request(), receive(), deliver()):
                    group.create_task(coro)
        finally:
            if upstream:
                upstream.close()
            client.close()
            connections.discard(task)

    server = await asyncio.start_server(relay, "127.0.0.1", 0)
    try:
        yield "http://127.0.0.1:" + str(server.sockets[0].getsockname()[1])
    finally:
        server.close()
        await server.wait_closed()
        tasks = list(connections)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def link_threshold(history):
    """Fit once on an independent healthy window, without using the injected delay."""
    if len(history) < 5 or any(v <= 0 for v in history):
        raise ValueError("Insufficient calibration")
    return 0.16 + min(0.30, max(0, median(history) - 0.04))


async def measure_link(client, upstream, delay):
    async with delayed_link(upstream.port, delay) as address:
        windows = []
        for phase in ("calibration", "healthy", "limited"):
            mode = "healthy" if phase == "calibration" else phase
            async with client.post(upstream.make_url("/profile/" + mode)) as response:
                response.raise_for_status()
            records = []
            async with TestServer(make_gateway(address, records=records)) as gw:
                url = str(gw.make_url("/")).rstrip("/")
                rows = [await stream(client, url, str(i)) for i in range(6)]
                async with client.get(gw.make_url("/metrics")) as response:
                    snapshot = await response.json()
            if len(records) != 6 or any(r["outcome"] != "success" for r in rows):
                raise RuntimeError("Incomplete timing window")
            timings = [r["upstream_first_s"] for r in records[1:]]
            window = {
                "phase": phase,
                "samples_s": timings,
                "rows": rows[1:],
                "gap": snapshot["gap"],
                "fresh_count": snapshot["fresh_count"],
                "fresh_max": snapshot["fresh_max"],
            }
            if phase == "calibration":
                threshold = link_threshold(timings)
            else:
                # Counterfactual decisions under identical demand, no scale write.
                for key, limit in (("fixed", 0.16), ("calibrated", threshold)):
                    target, reason = ConfirmedPolicy(threshold=limit).decide(
                        4,
                        1,
                        12,
                        median(timings),
                        snapshot["gap"],
                        False,
                        fresh_count=snapshot["fresh_count"],
                        fresh_max=snapshot["fresh_max"],
                    )
                    window[key] = {"target": target, "reason": reason, "threshold_s": limit}
            windows.append(window)
        return {"delay_ms": int(delay * 1000), "windows": windows}


async def errors(client, upstream):
    rows = []
    async with TestServer(make_gateway(str(upstream.make_url("/")), active_limit=8)) as gw:
        url = str(gw.make_url("/")).rstrip("/")
        for profile in ("throttle", "unavailable", "healthy"):
            async with client.post(upstream.make_url("/profile/" + profile)) as response:
                response.raise_for_status()

            async def one(index):
                details = {}
                reply = await stream(client, url, str(index), details=details)
                return {**reply, **details}

            results = await asyncio.gather(*(one(i) for i in range(8)))
            async with client.get(gw.make_url("/metrics")) as response:
                m = await response.json()
            rows.append(
                {
                    "profile": profile,
                    "rows": results,
                    "outstanding": m["outstanding"],
                    "active": m["active"],
                    "recent_throttles": m["throttled"],
                }
            )
    return rows


async def run():
    async with (
        ClientSession(connector=TCPConnector(limit=0), timeout=ClientTimeout(total=5)) as client,
        TestServer(make_upstream()) as upstream,
    ):
        links = [await measure_link(client, upstream, d) for d in (0, 0.05, 0.15, 0.3)]
        return {
            "transport": "loopback TCP, upstream to gateway only",
            "delay": links,
            "errors": await errors(client, upstream),
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    path = parser.parse_args().output
    data = asyncio.run(run())
    with path.open("x") as handle:
        json.dump(data, handle, indent=2, allow_nan=False)
        handle.write("\n")
    for row in data["delay"]:
        print(
            row["delay_ms"],
            [
                (
                    round(median(w["samples_s"]) * 1000, 1),
                    w["fixed"]["target"],
                    w["calibrated"]["target"],
                )
                for w in row["windows"][1:]
            ],
        )
    for block in data["errors"]:
        print(block["profile"], [r.get("upstream_status", r["outcome"]) for r in block["rows"]])
