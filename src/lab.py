"""Open-loop client and Kubernetes experiment driver. All times are process-relative."""
import argparse
import asyncio
import gzip
import json
import os
import random
import time
from collections import Counter
from pathlib import Path
from statistics import median

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, web

from src.cluster import Cluster
from src.policy import AdaptivePolicy, Policy

LANES = ('one', 'four', 'cpu', 'concurrency', 'guard', 'plus', 'sensitive')
FOLLOWUP = ('guard', 'concurrency', 'adaptive')
SCENARIOS = {
    'burst': [('healthy', 3, 7), ('healthy', 18, 32)],
    'limited': [('limited', 21, 11)],
    'mixed': [('limited', 15, 12), ('healthy', 17, 33), ('healthy', 12, 4)],
    'decode': [('decode', 20, 13)],
    'cancel': [('decode', 8, 16)],
}
if os.getenv('FOLLOWUP') == '1':
    LANES = FOLLOWUP
    SCENARIOS = {key: SCENARIOS[key] for key in ('limited', 'mixed', 'decode')}
    SCENARIOS['persistent'] = [('limited', 8, 11), ('limited', 7, 25)]
LIVE = {}


def trace(scenario, seed):
    rng = random.Random(seed)
    events = []
    start = 0
    for phase, (_, length, rate) in enumerate(SCENARIOS[scenario]):
        for i in range(rate * length):
            offset = start + (i + rng.uniform(.1, .9)) / rate
            events.append((offset, phase, scenario == 'cancel' and i % 3 == 0))
        start += length
    return events


async def stream(session, url, rid, cancel=False):
    started = time.monotonic()
    first = previous = None
    gap = 0
    chunks = []
    done = False
    try:
        async with session.get(url + '/stream', params={'rid': rid}) as r:
            outcome = f'http_{r.status}'
            if r.status == 200:
                async for line in r.content:
                    if line.startswith(b'event: done'):
                        done = True
                    if line.startswith(b'data: ') and b'"index"' in line:
                        now = time.monotonic()
                        chunks.append(json.loads(line[6:])['index'])
                        if first is None:
                            first = now - started
                        if previous is not None:
                            gap = max(gap, now - previous)
                        previous = now
                        if cancel:
                            break
                outcome = 'success' if done and chunks == list(range(5)) else 'truncated'
                if cancel and chunks:
                    outcome = 'cancelled'
    except (ClientError, asyncio.TimeoutError) as error:
        outcome = type(error).__name__
    return dict(outcome=outcome, first_s=first, gap_s=gap,
                duration_s=time.monotonic() - started)


async def profile(session, lane, name):
    async with session.post(f'http://up-{lane}:8080/profile/{name}') as r:
        r.raise_for_status()
        await r.read()


async def wait_ready(cluster, lane, target):
    async with asyncio.timeout(90):
        while True:
            pods, scheduled = await cluster.pods(lane)
            if len(pods) == target == scheduled:
                return pods
            await asyncio.sleep(.4)


async def trial(cluster, lane, scenario, seed, output, barrier):
    session = cluster.session
    target = 4 if lane == 'four' else 1
    if lane != 'cpu':
        await cluster.scale(lane, target)
    pods = await wait_ready(cluster, lane, target)
    await profile(session, lane, SCENARIOS[scenario][0][0])
    policy = Policy(guard=lane != 'concurrency', threshold=.32 if lane == 'sensitive' else .16)
    if lane == 'adaptive':
        policy = AdaptivePolicy()
    samples, rows = [], []
    inflight = Counter()
    previous_cpu = {}
    phases = SCENARIOS[scenario]
    duration = sum(length for _, length, _ in phases)
    plan = trace(scenario, seed)
    await barrier.wait()
    origin = time.monotonic()
    good = 0

    async def switch_profiles():
        offset = 0
        for name, length, _ in phases:
            if offset:
                await asyncio.sleep(max(0, origin + offset - time.monotonic()))
                await profile(session, lane, name)
            offset += length

    async def monitor():
        nonlocal pods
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
                          observed=len(observed), timely=good, **stages)
            samples.append(sample)
            LIVE[lane] = sample
            await asyncio.sleep(.48)

    async def send(i, offset, phase, cancel):
        nonlocal good
        await asyncio.sleep(max(0, origin + offset - time.monotonic()))
        lag = time.monotonic() - origin - offset
        pod = min(pods, key=lambda p: inflight[p], default=None)
        if not pod or sum(inflight.values()) >= 64 + 4 * len(pods):
            result = dict(outcome='queue_full' if pod else 'no_ready', first_s=None,
                          gap_s=0, duration_s=0)
            pod = None
        else:
            inflight[pod] += 1
            try:
                result = await stream(session, pods[pod], str(i), cancel)
            finally:
                inflight[pod] -= 1
        if result['outcome'] == 'success' and result['first_s'] <= .5:
            good += 1
        rows.append(dict(rid=i, scheduled_s=offset, phase=phase, lag_s=lag,
                         pod=pod, cancel_requested=cancel, **result))

    async with asyncio.TaskGroup() as group:
        observer = group.create_task(monitor())
        group.create_task(switch_profiles())
        await asyncio.gather(*(send(i, *event) for i, event in enumerate(plan)),
                             asyncio.sleep(duration))
        elapsed = time.monotonic() - origin
        observer.cancel()
    result = dict(lane=lane, scenario=scenario, seed=seed, elapsed_s=elapsed,
                  samples=samples, rows=sorted(rows, key=lambda row: row['rid']))
    path = output / f'{scenario}-{seed}-{lane}.json.gz'
    with gzip.open(path.with_suffix('.tmp'), 'wt') as f:
        json.dump(result, f, separators=(',', ':'))
    path.with_suffix('.tmp').replace(path)
    counts = Counter(r['outcome'] for r in rows)
    print(path.name, counts, 'max ready', max(s['ready'] for s in samples), flush=True)


async def expose(request):
    lines = []
    for lane, sample in LIVE.items():
        for key, value in sample.items():
            if key != 'reason':
                lines.append(f'lab_{key}{{lane="{lane}"}} {value}')
        reason = sample['reason']
        lines.append(f'lab_action{{lane="{lane}",reason="{reason}"}} 1')
    return web.Response(text='\n'.join(lines) + '\n')


async def run(args):
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=False)
    app = web.Application()
    app.router.add_get('/metrics', expose)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, '0.0.0.0', 9091).start()
    try:
        async with ClientSession(connector=TCPConnector(limit=0),
                                 timeout=ClientTimeout(total=20)) as session:
            cluster = Cluster(session)
            for seed in args.seeds:
                scenarios = list(args.scenarios)
                rng = random.Random(seed)
                rng.shuffle(scenarios)
                for scenario in scenarios:
                    lanes = list(args.lanes)
                    rng.shuffle(lanes)
                    # Expire the previous trial's four-second observation window.
                    await asyncio.sleep(4.1)
                    barrier = asyncio.Barrier(len(lanes))
                    async with asyncio.TaskGroup() as group:
                        for lane in lanes:
                            group.create_task(trial(cluster, lane, scenario, seed, output, barrier))
    finally:
        await runner.cleanup()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--seeds', nargs='+', type=int, default=list(range(4161, 4166)))
    parser.add_argument('--scenarios', nargs='+', choices=SCENARIOS, default=list(SCENARIOS))
    parser.add_argument('--lanes', nargs='+', choices=LANES, default=list(LANES))
    parser.add_argument('--output', default='/tmp/trials')
    asyncio.run(run(parser.parse_args()))
