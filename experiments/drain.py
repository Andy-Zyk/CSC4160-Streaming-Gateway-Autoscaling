"""Verify that a real Deployment scale-in lets accepted SSE streams finish."""

import asyncio
import json
import sys
import time

from aiohttp import ClientSession, ClientTimeout

from src.cluster import Cluster
from src.lab import profile, stream, wait_ready


async def verify(lane="plus", live=False):
    async with ClientSession(timeout=ClientTimeout(total=20)) as session:
        cluster = Cluster(session)
        try:
            await cluster.scale(lane, 2)
            pods = await wait_ready(cluster, lane, 2)
            await profile(session, lane, "decode")
            tasks = {}
            async with asyncio.TaskGroup() as group:
                for name, url in pods.items():
                    tasks[name] = [
                        group.create_task(stream(session, url, f"drain-{i}"))
                        for i in range(20)
                    ]
                async with asyncio.timeout(5):
                    while True:
                        states = await asyncio.gather(
                            *(cluster.metrics(url) for url in pods.values())
                        )
                        if all(
                            state and state["outstanding"] == 20 for state in states
                        ):
                            break
                        await asyncio.sleep(0.02)
                start = time.monotonic()
                await cluster.scale(lane, 1)
                if live:
                    async with asyncio.timeout(35):
                        while True:
                            remaining, _ = await cluster.pods(lane)
                            done = sum(
                                t.done() and t.result()["outcome"] == "success"
                                for group in tasks.values()
                                for t in group
                            )
                            print(
                                json.dumps(
                                    {
                                        "t": time.monotonic() - start,
                                        "complete": done,
                                        "ready": len(remaining),
                                    }
                                ),
                                flush=True,
                            )
                            if (
                                all(t.done() for group in tasks.values() for t in group)
                                and len(remaining) == 1
                            ):
                                break
                            await asyncio.sleep(0.1)
                else:
                    remaining = await wait_ready(cluster, lane, 1)
            departed = pods.keys() - remaining.keys()
            if len(departed) != 1:
                raise RuntimeError(
                    "Cannot attribute streams to one retiring Pod after scale-in: "
                    f"initial={sorted(pods)}, ready_after={sorted(remaining)}"
                )
            (exiting,) = departed
            completed = [t.result() for t in tasks[exiting]]
            if any(
                t.result()["outcome"] != "success"
                for group in tasks.values()
                for t in group
            ):
                raise RuntimeError("An accepted stream did not complete")
            return {
                "accepted": 40,
                "successful": 40,
                "exiting_pod_success": len(completed),
                "replicas_before": 2,
                "replicas_after": len(remaining),
                "slowest_exiting_stream_s": max(r["duration_s"] for r in completed),
                "scale_to_drained_s": time.monotonic() - start,
            }
        finally:
            try:
                await profile(session, lane, "healthy")
            finally:
                await cluster.scale(lane, 1)


if __name__ == "__main__":
    if "--study" in sys.argv:
        import fcntl

        with open("/tmp/queue-study.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            print(json.dumps(asyncio.run(verify("adaptive-fixed-local", live=True))))
    else:
        print(json.dumps(asyncio.run(verify()), indent=2))
