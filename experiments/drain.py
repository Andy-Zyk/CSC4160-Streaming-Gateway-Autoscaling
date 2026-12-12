"""Verify that a real Deployment scale-in lets accepted SSE streams finish."""
import asyncio
import json
import time

from aiohttp import ClientSession, ClientTimeout

from src.cluster import Cluster
from src.lab import profile, stream, wait_ready


async def verify():
    lane = 'plus'
    async with ClientSession(timeout=ClientTimeout(total=20)) as session:
        cluster = Cluster(session)
        await cluster.scale(lane, 2)
        pods = await wait_ready(cluster, lane, 2)
        await profile(session, lane, 'decode')
        try:
            tasks = {}
            async with asyncio.TaskGroup() as group:
                for name, url in pods.items():
                    tasks[name] = [group.create_task(stream(session, url, f'drain-{i}'))
                                   for i in range(20)]
                async with asyncio.timeout(5):
                    while True:
                        states = await asyncio.gather(*(cluster.metrics(url) for url in pods.values()))
                        if all(state and state['outstanding'] == 20 for state in states):
                            break
                        await asyncio.sleep(.02)
                start = time.monotonic()
                await cluster.scale(lane, 1)
                remaining = await wait_ready(cluster, lane, 1)
            exiting, = pods.keys() - remaining.keys()
            completed = [t.result() for t in tasks[exiting]]
            if any(t.result()['outcome'] != 'success' for group in tasks.values() for t in group):
                raise RuntimeError('An accepted stream did not complete')
            return dict(accepted=40, successful=40, exiting_pod_success=len(completed),
                        replicas_before=2, replicas_after=len(remaining),
                        slowest_exiting_stream_s=max(r['duration_s'] for r in completed),
                        scale_to_drained_s=time.monotonic() - start)
        finally:
            await profile(session, lane, 'healthy')
            await cluster.scale(lane, 1)


if __name__ == '__main__':
    print(json.dumps(asyncio.run(verify()), indent=2))
