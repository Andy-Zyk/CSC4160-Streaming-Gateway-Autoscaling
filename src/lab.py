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

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector

from src.cluster import Cluster
from src.control import LIVE, metrics_server, watch
from src.synthetic import SyntheticStream

LANES = ('one', 'four', 'cpu', 'concurrency', 'guard', 'plus', 'sensitive')
FOLLOWUP = ('guard', 'concurrency', 'adaptive')
MAIN = {
    'burst': [('healthy', 3, 7), ('healthy', 18, 32)],
    'limited': [('limited', 21, 11)],
    'mixed': [('limited', 15, 12), ('healthy', 17, 33), ('healthy', 12, 4)],
    'decode': [('decode', 20, 13)],
    'cancel': [('decode', 8, 16)],
}
WORKLOADS = {**MAIN, 'persistent': [('limited', 8, 11), ('limited', 7, 25)],
             'unrecovered': [('limited', length, rate) for _, length, rate in MAIN['mixed']]}
SCENARIOS = MAIN
if os.getenv('FOLLOWUP') == '1':
    LANES = FOLLOWUP
    SCENARIOS = {key: WORKLOADS[key] for key in ('limited', 'mixed', 'decode', 'persistent')}


def trace(scenario, seed):
    rng = random.Random(seed)
    events = []
    start = 0
    for phase, (_, length, rate) in enumerate(WORKLOADS[scenario]):
        for i in range(rate * length):
            offset = start + (i + rng.uniform(.1, .9)) / rate
            events.append((offset, phase, scenario == 'cancel' and i % 3 == 0))
        start += length
    return events


async def stream(session, url, rid, cancel=False, *, started=None, details=None, gaps=None):
    started = time.monotonic() if started is None else started
    first = previous = None
    gap = 0
    parser = SyntheticStream()
    try:
        async with session.get(url + '/stream', params={'rid': rid}) as r:
            outcome = f'http_{r.status}'
            if details is not None:
                details['http_status'] = r.status
                if 'X-Gateway-Queue-S' in r.headers:
                    details['gateway_wait_s'] = float(r.headers['X-Gateway-Queue-S'])
                if 'X-Upstream-Status' in r.headers:
                    details['upstream_status'] = int(r.headers['X-Upstream-Status'])
            if r.status == 200:
                if r.content_type != 'text/event-stream':
                    return dict(outcome='invalid_content_type', first_s=None, gap_s=0,
                                duration_s=time.monotonic() - started)
                async for line in r.content:
                    if parser.feed(line):
                        now = time.monotonic()
                        if first is None:
                            first = now - started
                            if details is not None:
                                details['first_s'] = first
                        if previous is not None:
                            gap = max(gap, now - previous)
                            if gaps is not None:
                                gaps.append(now - previous)
                        previous = now
                        if cancel:
                            break
                outcome = parser.outcome
                if details is not None:
                    details.update(chunks=parser.chunks, end_event=parser.done)
                if cancel and parser.chunks:
                    outcome = 'cancelled'
    except (ClientError, asyncio.TimeoutError, ValueError) as error:
        outcome = type(error).__name__
    return dict(outcome=outcome, first_s=first, gap_s=gap,
                duration_s=time.monotonic() - started)


async def profile(session, lane, name, upstream=None):
    upstream = upstream or f'http://up-{lane}:8080'
    async with session.post(f'{upstream}/profile/{name}') as r:
        r.raise_for_status()
        await r.read()


async def wait_ready(cluster, lane, target):
    async with asyncio.timeout(90):
        while True:
            pods, scheduled = await cluster.pods(lane)
            if len(pods) == target == scheduled:
                return pods
            await asyncio.sleep(.4)


async def trial(cluster, lane, scenario, seed, output, barrier, upstream=None, *,
                dispatch=None, strategy=None, on_sample=None, stop=None):
    session = cluster.session
    target = 4 if lane == 'four' else 1
    if lane != 'cpu':
        await cluster.scale(lane, target)
    pods = await wait_ready(cluster, lane, target)
    if dispatch is not None:
        dispatch.update(pods)
    phases = WORKLOADS[scenario]
    await profile(session, lane, phases[0][0], upstream)
    samples, rows = [], []
    inflight = Counter()
    duration = sum(length for _, length, _ in phases)
    plan = trace(scenario, seed)
    await barrier.wait()
    origin = time.monotonic()
    good = 0
    changes = []
    outcomes = Counter()

    async def deadline(offset):
        delay = max(0, origin + offset - time.monotonic())
        if stop is None:
            await asyncio.sleep(delay)
            return False
        try:
            async with asyncio.timeout(delay):
                await stop.wait()
        except TimeoutError:
            pass
        return stop.is_set()

    async def switch_profiles():
        offset = 0
        for name, length, _ in phases:
            if offset:
                if await deadline(offset):
                    return
                sent = time.monotonic() - origin
                await profile(session, lane, name, upstream)
                changes.append(dict(planned_s=offset, sent_s=sent, ack_s=time.monotonic()-origin,
                                    profile=name))
            offset += length

    async def monitor():
        nonlocal pods
        async for pods, sample in watch(cluster, lane, origin, duration,
                                        strategy=strategy, dispatch=dispatch):
            sample['timely'] = good
            if dispatch is not None:
                sample.update(completed=outcomes['success'], rejected=outcomes['queue_full'],
                              offered=dispatch.arrivals, ready_pods=sorted(pods))
                if on_sample:
                    on_sample(dict(sample, first_use_s={
                        name: assigned - origin for name, assigned in dispatch.first_use.items()
                    }))
            samples.append(sample)
            LIVE[lane] = sample
            if upstream and sample['target'] != sample['desired']:
                print(f"{scenario} {seed} {lane} at {sample['t']:.2f}s "
                      f"{sample['reason']} {sample['desired']} -> {sample['target']} "
                      f"upstream={sample['upstream'] * 1000:.0f}ms "
                      f"fresh_max={sample['fresh_max'] * 1000:.0f}ms "
                      f"n={sample['fresh_count']}", flush=True)

    async def send(i, offset, phase, cancel):
        nonlocal good
        if await deadline(offset):
            return
        lag = time.monotonic() - origin - offset
        pod = min(pods, key=lambda p: inflight[p], default=None)
        if dispatch is not None:
            ticket = dispatch.arrive()
            lag = ticket.start - origin - offset
            result = dict(gap_s=0, first_s=None, arrival_order=ticket.order,
                          admission_limit=dispatch.limit, arrived_s=ticket.start-origin)
            try:
                async with asyncio.timeout(max(0, ticket.start + 20 - time.monotonic())):
                    async with dispatch.route(ticket):
                        if ticket.error:
                            result['outcome'] = ticket.error
                        else:
                            reply = await stream(session, ticket.url, str(i), cancel,
                                                 started=ticket.start, details=result)
                            result.update(reply)
            except TimeoutError:
                result['outcome'] = 'TimeoutError'
            pod = ticket.pod
            result.update(dispatch_order=ticket.slot,
                          assigned_s=None if pod is None else ticket.assigned-origin,
                          duration_s=time.monotonic()-ticket.start)
        elif not pod or sum(inflight.values()) >= 64 + 4 * len(pods):
            result = dict(outcome='queue_full' if pod else 'no_ready', first_s=None,
                          gap_s=0, duration_s=0)
            pod = None
        else:
            inflight[pod] += 1
            try:
                result = await stream(session, pods[pod], str(i), cancel)
            finally:
                inflight[pod] -= 1
        outcomes[result['outcome']] += 1
        if result['outcome'] == 'success' and result['first_s'] <= .5:
            good += 1
            if dispatch is not None:
                dispatch.timely_ends.append(time.monotonic())
        rows.append(dict(rid=i, scheduled_s=offset, phase=phase, lag_s=lag,
                         pod=pod, cancel_requested=cancel, **result))

    async with asyncio.TaskGroup() as group:
        observer = group.create_task(monitor())
        group.create_task(switch_profiles())
        tasks = [group.create_task(send(i, *event)) for i, event in enumerate(plan)]
        await asyncio.gather(*tasks, deadline(duration))
        elapsed = time.monotonic() - origin
        observer.cancel()
    result = dict(lane=lane, scenario=scenario, seed=seed, elapsed_s=elapsed,
                  samples=samples, rows=sorted(rows, key=lambda row: row['rid']))
    if dispatch is not None:
        if dispatch.outstanding:
            raise RuntimeError('Leaked reservation')
        result.update(schema=2, strategy=strategy or lane, admission=dispatch.admission,
                      routing=dispatch.routing, switches=changes)
        if on_sample:
            on_sample(dict(t=elapsed, final=True, stopped=bool(stop and stop.is_set()),
                           offered=len(rows), completed=outcomes['success'], timely=good,
                           rejected=outcomes['queue_full']))
    path = output / f'{scenario}-{seed}-{lane}.json.gz'
    with gzip.open(path.with_suffix('.tmp'), 'wt') as f:
        json.dump(result, f, separators=(',', ':'))
    path.with_suffix('.tmp').replace(path)
    counts = Counter(r['outcome'] for r in rows)
    print(path.name, counts, 'max ready', max((s['ready'] for s in samples), default=0), flush=True)


async def run(args):
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=False)
    runner = await metrics_server()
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
    available = (*LANES, 'confirmed') if LANES == FOLLOWUP else LANES
    parser.add_argument('--lanes', nargs='+', choices=available, default=list(LANES))
    parser.add_argument('--output', default='/tmp/trials')
    asyncio.run(run(parser.parse_args()))
