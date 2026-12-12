"""Observe live gateway metrics, reconcile replica targets and expose decisions."""
import asyncio
import time
from statistics import median

from aiohttp import ClientSession, web

from src.cluster import Cluster
from src.policy import AdaptivePolicy, Policy

LIVE = {}


async def watch(cluster, lane, origin, duration=float('inf')):
    policy = Policy(guard=lane != 'concurrency', threshold=.32 if lane == 'sensitive' else .16)
    if lane == 'adaptive':
        policy = AdaptivePolicy()
    previous_cpu = {}
    next_tick = 0
    while True:
        (pods, scheduled), desired = await asyncio.gather(
            cluster.pods(lane), cluster.scale(lane))
        metrics = await asyncio.gather(*(cluster.metrics(url) for url in pods.values()))
        now = time.monotonic() - origin
        observed = {p: m for p, m in zip(pods, metrics) if m is not None}
        cpu = []
        for pod, m in observed.items():
            if pod in previous_cpu:
                then, total = previous_cpu[pod]
                cpu.append((m['cpu_seconds'] - total) / (now - then))
            previous_cpu[pod] = now, m['cpu_seconds']
        previous_cpu = {pod: previous_cpu[pod] for pod in observed}
        values = list(observed.values())
        outstanding = sum(m['outstanding'] for m in values)
        active = sum(m['active'] for m in values)
        peak = max((m['peak_rss_kib'] for m in values), default=0)
        stages = {k: median([m[k] for m in values if m[k] > 0] or [0])
                  for k in ('upstream', 'queue', 'gap')}
        reason = 'observe'
        target = desired
        if now >= next_tick and now < duration and len(observed) == len(pods) == desired:
            next_tick = now + 1.9
            if lane in ('guard', 'concurrency', 'sensitive', 'adaptive'):
                pressure = max(cpu, default=0) >= .35 or peak >= 100 * 1024
                target, reason = policy.decide(
                    now, desired, outstanding, pressure=pressure,
                    throttled=any(m['throttled'] for m in values), **stages)
            elif lane == 'plus' and now >= 4:
                target, reason = 2, 'paired-step'
            if lane == 'adaptive' and reason == 'hold':
                next_tick = now + .45
            if target != desired:
                await cluster.scale(lane, target)
        sample = dict(t=now, ready=len(pods), scheduled=scheduled, desired=desired,
                      target=target, reason=reason, outstanding=outstanding,
                      queued=outstanding - active, cpu=sum(cpu), peak_rss_kib=peak,
                      observed=len(observed), **stages)
        yield pods, sample
        await asyncio.sleep(.48)


async def expose(request):
    lines = []
    for lane, sample in LIVE.items():
        for key, value in sample.items():
            if key != 'reason':
                lines.append(f'lab_{key}{{lane="{lane}"}} {value}')
        reason = sample['reason']
        lines.append(f'lab_action{{lane="{lane}",reason="{reason}"}} 1')
    return web.Response(text='\n'.join(lines) + '\n')


async def metrics_server():
    app = web.Application()
    app.router.add_get('/metrics', expose)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, '0.0.0.0', 9091).start()
    return runner


async def live():
    server = await metrics_server()
    try:
        async with ClientSession() as session:
            async for _, sample in watch(Cluster(session), 'guard', time.monotonic()):
                LIVE['guard'] = sample
                if sample['reason'] not in ('observe', 'steady'):
                    print(sample, flush=True)
    finally:
        await server.cleanup()


if __name__ == '__main__':
    asyncio.run(live())
