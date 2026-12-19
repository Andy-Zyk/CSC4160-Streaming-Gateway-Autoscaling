"""Observe live gateway metrics, reconcile replica targets and expose decisions."""
import asyncio
import math
import time
from statistics import median

from aiohttp import ClientSession, web

from src.cluster import Cluster
from src.policy import AdaptivePolicy, ConfirmedPolicy, Policy
from src.probe import AgeAwarePolicy, Observation

LIVE = {}


async def watch(cluster, lane, origin, duration=float('inf'), *, dispatch=None, strategy=None):
    policies = {'guard': Policy(), 'concurrency': Policy(guard=False),
                'sensitive': Policy(threshold=.32), 'adaptive': AdaptivePolicy(),
                'confirmed': ConfirmedPolicy(), 'age': AgeAwarePolicy(),
                'noage': AgeAwarePolicy(age=False), 'nofeedback': AgeAwarePolicy(feedback=False)}
    strategy = strategy or lane
    policy = policies.get(strategy)
    probing = isinstance(policy, AgeAwarePolicy)
    if probing and dispatch is None:
        raise ValueError('Age-aware policies require an ingress ledger')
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
                if now > then:
                    cpu.append((m['cpu_seconds'] - total) / (now - then))
            previous_cpu[pod] = now, m['cpu_seconds']
        previous_cpu = {pod: previous_cpu[pod] for pod in observed}
        values = list(observed.values())
        sampled = sum(m['outstanding'] for m in values)
        ledger = {}
        if dispatch is not None:
            dispatch.update(pods)
            ledger = dispatch.snapshot()
            ledger['oldest_s'] = max([ledger['oldest_s']] +
                                     [m.get('oldest_wait_s', 0) for m in values])
            ledger['gateway_outstanding'] = sampled
            ledger['pod_active'] = {p: m['active'] for p, m in observed.items()}
            ledger['pod_waiting'] = {p: m['outstanding'] - m['active'] for p, m in observed.items()}
        outstanding = ledger.pop('outstanding', sampled)
        active = sum(m['active'] for m in values)
        peak = max((m['peak_rss_kib'] for m in values), default=0)
        stages = {k: median([m[k] for m in values if m[k] > 0] or [0])
                  for k in ('upstream', 'queue', 'gap')}
        fresh = {'fresh_count': sum(m.get('fresh_count', 0) for m in values),
                 'fresh_max': max((m.get('fresh_max', 0) for m in values), default=0)}
        reason = 'observe'
        target = desired
        extra = {}
        complete = bool(pods) and len(observed) == len(pods)
        if policy and not complete:
            # A gap in observations is not idle time. Require stabilization again.
            policy.last_busy = now
            policy.hold_since = None
            if isinstance(policy, AdaptivePolicy):
                policy.last_observation = None
        if isinstance(policy, ConfirmedPolicy):
            extra.update(fresh)
        if probing:
            rate = dispatch.goodput(time.monotonic(), policy.window)
            used = {pod: dispatch.first_use[pod]-origin if pod in dispatch.first_use else None
                    for pod in pods}
            extra['observation'] = Observation(ledger['oldest_s'], rate, dispatch.arrivals,
                                               used, complete=complete)
            ledger['goodput_2s'] = rate
        due = now >= next_tick and now < duration and complete and len(pods) == desired
        if due or (probing and not complete):
            if due:
                next_tick = now + 1.9
            if policy is not None:
                pressure = max(cpu, default=0) >= .35 or peak >= 100 * 1024
                target, reason = policy.decide(
                    now, desired, outstanding, pressure=pressure,
                    throttled=any(m['throttled'] for m in values), **stages, **extra)
            elif strategy == 'plus' and now >= 4:
                target, reason = 2, 'paired-step'
            if ((strategy in ('adaptive', 'confirmed') or probing) and reason == 'hold') or (
                    probing and reason in ('measuring', 'age-probe', 'probe', 'cooldown')):
                next_tick = now + .45
            if target != desired:
                await cluster.scale(lane, target)
        if probing:
            ledger['probe_result'] = policy.last_result
            ledger['probe_start_s'] = policy.probe.started if policy.probe else None
        sample = dict(t=now, ready=len(pods), scheduled=scheduled, desired=desired,
                      target=target, reason=reason, outstanding=outstanding,
                      queued=sampled - active + ledger.get('ingress', 0),
                      cpu=sum(cpu), peak_rss_kib=peak,
                      observed=len(observed), **stages, **fresh, **ledger)
        yield pods, sample
        await asyncio.sleep(.48)


def _escape_label(value):
    return str(value).replace('\\', '\\\\').replace('\n', '\\n').replace('"', '\\"')


async def expose(request):
    lines = []
    for lane, sample in LIVE.items():
        lane_label = _escape_label(lane)
        for key, value in sample.items():
            if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
                lines.append(f'lab_{key}{{lane="{lane_label}"}} {value}')
        reason = _escape_label(sample['reason'])
        lines.append(f'lab_action{{lane="{lane_label}",reason="{reason}"}} 1')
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
