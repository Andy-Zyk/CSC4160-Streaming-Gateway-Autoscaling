"""Exercise real controller restarts on one dedicated, otherwise idle study lane."""

import asyncio
import json
import sys
import time

from aiohttp import ClientSession

from src.cluster import Cluster
from src.control import watch
from src.dispatch import Dispatcher
from src.lab import wait_ready

LANE = "slot-13"


class LossyCluster(Cluster):
    remaining = 0

    async def metrics(self, url):
        if self.remaining:
            self.remaining -= 1
            return None
        return await super().metrics(url)


async def controller(child):
    async with ClientSession() as session:
        cluster = LossyCluster(session)
        if cluster.namespace != "p1-study":
            raise RuntimeError("Dedicated namespace required")
        if child == "drop":
            # At two replicas, drop two entire cycles and one partial cycle.
            cluster.remaining = 5
        async for _, s in watch(
            cluster, LANE, time.monotonic(), strategy="age", dispatch=Dispatcher("fixed", "fifo")
        ):
            print(
                json.dumps({k: s[k] for k in ("t", "ready", "observed", "target", "reason")}),
                flush=True,
            )


async def exercise():
    async with ClientSession() as session:
        cluster = Cluster(session)
        if cluster.namespace != "p1-study":
            raise RuntimeError("Dedicated namespace required")
        await cluster.scale(LANE, 2)
        try:
            await wait_ready(cluster, LANE, 2)
            await asyncio.sleep(4.1)
            traces = {}
            for name in ("drop", "restart"):
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-u",
                    "-m",
                    "src.resilience",
                    name,
                    stdout=asyncio.subprocess.PIPE,
                )
                traces[name] = []
                try:
                    async with asyncio.timeout(35):
                        while True:
                            line = await proc.stdout.readline()
                            if not line:
                                raise RuntimeError("Controller exited early")
                            s = json.loads(line)
                            traces[name].append(s)
                            if name == "drop" and s["reason"] == "stabilize":
                                break
                            if name == "restart" and s["ready"] == 1:
                                break
                finally:
                    if proc.returncode is None:
                        proc.terminate()
                    await proc.wait()
            print(json.dumps(traces, indent=2))
        finally:
            await cluster.scale(LANE, 1)


if __name__ == "__main__":
    import fcntl

    if len(sys.argv) == 1:
        with open("/tmp/p1.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            asyncio.run(exercise())
    else:
        asyncio.run(controller(sys.argv[1]))
