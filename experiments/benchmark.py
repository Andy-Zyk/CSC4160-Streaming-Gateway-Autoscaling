"""Separate-process HTTP benchmark with seeded open-loop arrivals."""
import argparse
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import signal
import sys
import time

import aiohttp
import psutil

ROOT = Path(__file__).resolve().parents[1]
if not __package__:
    sys.path.insert(0, str(ROOT))
from src.lab import stream

CONFIG = {
    'duration_s': 8, 'seeds': [20261115, 20261116, 20261117], 'replicas': [1, 4],
    'active_per_gateway': 4, 'total_queue_slots': 64, 'slo_s': .5,
    'healthy': {'capacity': 64, 'first_delay': .04, 'gap': .04},
    'slow_upstream': {'capacity': 4, 'first_delay': .4, 'gap': .05},
    'phases': {'steady': [[0, 8, 8]], 'burst': [[0, 2, 8], [2, 5, 35], [5, 8, 8]],
               'slow_upstream': [[0, 8, 10]]},
    'request_timeout_s': 20, 'sample_interval_s': .25, 'order_seed': 4160,
}


def verify_smoke(folder):
    """Require matching successful streams at all three stages, without a speed threshold."""
    expected = {str(i) for i in range(len(arrivals('steady', 1234)))}
    for name in ('client', 'gateway-0', 'upstream'):
        rows = [json.loads(line) for line in (folder / f'{name}.jsonl').read_text().splitlines()]
        measured = [r for r in rows if not r['rid'].startswith('warm-')]
        if (len(measured) != len(expected) or {r['rid'] for r in measured} != expected
                or any(r['outcome'] != 'success' for r in measured)):
            raise ValueError(f'Incomplete smoke run at {name}')
        if name == 'client' and any(len(r['chunk_gaps_s']) != 4 for r in measured):
            raise ValueError('Expected four inter-chunk gaps per smoke request')


def arrivals(scenario, seed):
    rng = random.Random(seed)
    return [start + (i + rng.uniform(.1, .9)) / rate
            for start, end, rate in CONFIG['phases'][scenario]
            for i in range(int((end - start) * rate))]


def append(path, row):
    with path.open('a') as output:
        output.write(json.dumps(row) + '\n')


async def spawn(role, log, **options):
    args = [sys.executable, str(ROOT / 'src/services.py'), role]
    if log is not None:
        args.extend(['--log', str(log)])
    for key, value in options.items():
        args.extend(['--' + key.replace('_', '-'), str(value)])
    process = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE,
                                                   stderr=asyncio.subprocess.PIPE)
    try:
        line = await asyncio.wait_for(process.stdout.readline(), 10)
        port = json.loads(line)['port']
        return process, f'http://127.0.0.1:{port}'
    except BaseException:
        if process.returncode is None:
            process.kill()
        await process.wait()
        raise


async def stop(process, log):
    if process.returncode is None:
        process.send_signal(signal.SIGTERM)
    try:
        _, errors = await asyncio.wait_for(process.communicate(), 5)
    except asyncio.TimeoutError:
        process.kill()
        _, errors = await process.communicate()
    if errors:
        log.write_bytes(errors)


async def trial(folder, scenario, replicas, seed):
    folder.mkdir(parents=True)
    processes = []
    monitor = None
    try:
        settings = CONFIG['slow_upstream' if scenario == 'slow_upstream' else 'healthy']
        upstream, upstream_url = await spawn('upstream', folder / 'upstream.jsonl', **settings)
        processes.append(upstream)
        urls = []
        for index in range(replicas):
            proc, url = await spawn('gateway', folder / f'gateway-{index}.jsonl',
                                    upstream=upstream_url, queue_limit=64 // replicas)
            processes.append(proc)
            urls.append(url)
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0),
                                         timeout=aiohttp.ClientTimeout(total=20)) as client:
            # Complete one request at each gateway before measured arrivals begin.
            for index, url in enumerate(urls):
                warmup = await stream(client, url, f'warm-{index}')
                if warmup['outcome'] != 'success':
                    raise RuntimeError(f"Gateway {index} failed warm-up: {warmup['outcome']}")
            for proc in processes:
                psutil.Process(proc.pid).cpu_percent()
            own = psutil.Process()
            tracked = [psutil.Process(p.pid) for p in processes]
            for p in [*tracked, own]:
                p.cpu_percent()
            started_utc = datetime.now(timezone.utc).isoformat()
            origin = time.perf_counter()
            done = asyncio.Event()

            async def sample():
                while not done.is_set():
                    try:
                        states = []
                        for url in urls + [upstream_url]:
                            async with client.get(url + '/metrics') as response:
                                states.append(await response.json())
                        append(folder / 'samples.jsonl', {
                            't': time.perf_counter() - origin,
                            'gateway_cpu_pct': sum(p.cpu_percent() for p in tracked[1:]),
                            'gateway_rss_mib': sum(p.memory_info().rss for p in tracked[1:]) / 2**20,
                            'upstream_cpu_pct': tracked[0].cpu_percent(),
                            'generator_cpu_pct': own.cpu_percent(),
                            'gateway_active': sum(s['active'] for s in states[:-1]),
                            'gateway_queued': sum(s['outstanding'] - s['active'] for s in states[:-1]),
                            'upstream_active': states[-1]['active'],
                            'upstream_queued': states[-1]['outstanding'] - states[-1]['active'],
                        })
                    except (aiohttp.ClientError, psutil.Error) as error:
                        append(folder / 'monitor-errors.jsonl', {'error': str(error)})
                    await asyncio.sleep(.25)

            monitor = asyncio.create_task(sample())

            async def request(index, offset):
                await asyncio.sleep(max(0, origin + offset - time.perf_counter()))
                sent = time.perf_counter()
                row = {'rid': str(index), 'scheduled_s': offset, 'sent_s': sent - origin,
                       'lag_s': sent - origin - offset, 'first_s': None, 'outcome': 'unknown'}
                gaps = []
                result = await stream(client, urls[index % replicas], str(index), gaps=gaps)
                row.update(first_s=result['first_s'], outcome=result['outcome'],
                           duration_s=result['duration_s'], chunk_gaps_s=gaps)
                append(folder / 'client.jsonl', row)

            trace = arrivals(scenario, seed)
            (folder / 'trace.json').write_text(json.dumps(trace))
            await asyncio.gather(*(request(i, t) for i, t in enumerate(trace)),
                                 asyncio.sleep(CONFIG['duration_s']))
            elapsed = time.perf_counter() - origin
            done.set()
            await monitor
            monitor = None
            meta = {'scenario': scenario, 'replicas': replicas, 'seed': seed,
                    'offered': len(trace), 'elapsed_s': elapsed, 'drain_s': max(0, elapsed - 8),
                    'started_utc': started_utc, 'finished_utc': datetime.now(timezone.utc).isoformat()}
            (folder / 'trial.json').write_text(json.dumps(meta, indent=2))
            print(f'{folder.name}: {len(trace)} requests; elapsed={elapsed:.2f}s', flush=True)
    finally:
        if monitor is not None:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)
        for index, process in enumerate(reversed(processes)):
            await stop(process, folder / f'stderr-{index}.log')


async def main(smoke=False):
    destination = ROOT / 'results' / ('smoke' if smoke else 'evaluation')
    destination.mkdir(exist_ok=True)
    manifest = {'config': CONFIG, 'platform': platform.platform(), 'python': sys.version,
                'aiohttp': aiohttp.__version__, 'logical_cpus': os.cpu_count(),
                'memory_bytes': psutil.virtual_memory().total,
                'source_sha256': {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                                  for p in [ROOT / 'src/services.py', ROOT / 'src/synthetic.py',
                                            ROOT / 'src/lab.py', Path(__file__).resolve(),
                                            ROOT / 'experiments/analyze.py']}}
    path = destination / 'manifest.json'
    if path.exists():
        raise RuntimeError('Refusing to overwrite an existing experiment. Archive it explicitly first.')
    path.write_text(json.dumps(manifest, indent=2))
    order = [(s, n, seed) for s in CONFIG['phases'] for n in CONFIG['replicas']
             for seed in CONFIG['seeds']]
    random.Random(CONFIG['order_seed']).shuffle(order)
    if smoke:
        order = [('steady', 1, 1234)]
    (destination / 'order.json').write_text(json.dumps(order))
    for index, (scenario, replicas, seed) in enumerate(order):
        folder = destination / f'{index:02d}-{scenario}-n{replicas}-s{seed}'
        await trial(folder, scenario, replicas, seed)
        if smoke:
            verify_smoke(folder)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--smoke', action='store_true')
    asyncio.run(main(parser.parse_args().smoke))
