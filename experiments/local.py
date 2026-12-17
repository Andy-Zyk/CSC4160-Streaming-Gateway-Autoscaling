"""Paired controller trials over loopback HTTP with prestarted gateway processes."""
import argparse
import asyncio
import json
import random
import sys
from contextlib import AsyncExitStack
from pathlib import Path

import aiohttp

from experiments.benchmark import spawn, stop
from src.cluster import GatewayPool
from src.lab import WORKLOADS, trial

POLICIES = ('guard', 'adaptive', 'confirmed', 'concurrency')


class LocalPool(GatewayPool):
    """Only routing eligibility changes. Existing streams keep their connections."""

    def __init__(self, session, urls):
        super().__init__(session)
        self.urls = urls
        self.enabled = 1

    async def scale(self, lane, target=None):
        if target is not None:
            if not 1 <= target <= len(self.urls):
                raise ValueError('Invalid local gateway count')
            self.enabled = target
        return self.enabled

    async def pods(self, lane):
        return {f'{lane}-{i}': url for i, url in enumerate(self.urls[:self.enabled])}, self.enabled


async def run_lane(output, scenario, seed, lane, barrier):
    async with AsyncExitStack() as stack:
        async def start(role, **options):
            proc, url = await spawn(role, None, **options)
            stack.push_async_callback(stop, proc, output / f'{scenario}-{seed}-{lane}-{proc.pid}.log')
            return url

        upstream = await start('upstream')
        urls = [await start('gateway', upstream=upstream) for _ in range(4)]
        session = await stack.enter_async_context(aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=0), timeout=aiohttp.ClientTimeout(total=20)))
        pool = LocalPool(session, urls)
        await trial(pool, lane, scenario, seed, output, barrier, upstream)


async def run(args):
    for values in (args.lanes, args.seeds, args.scenarios):
        if len(values) != len(set(values)):
            raise ValueError('Duplicate trial identifiers')
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = dict(backend='loopback-prestarted', platform=sys.platform, python=sys.version,
                    aiohttp=aiohttp.__version__, seeds=args.seeds, scenarios=args.scenarios,
                    lanes=args.lanes)
    (args.output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    for seed in args.seeds:
        rng = random.Random(seed)
        scenarios = list(args.scenarios)
        rng.shuffle(scenarios)
        for scenario in scenarios:
            lanes = list(args.lanes)
            rng.shuffle(lanes)
            barrier = asyncio.Barrier(len(lanes))
            async with asyncio.TaskGroup() as group:
                for lane in lanes:
                    group.create_task(run_lane(args.output, scenario, seed, lane, barrier))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seeds', nargs='+', type=int, default=[4301])
    parser.add_argument('--lanes', nargs='+', choices=POLICIES, default=list(POLICIES[:3]))
    parser.add_argument('--scenarios', nargs='+', choices=WORKLOADS, default=['persistent', 'mixed'])
    asyncio.run(run(parser.parse_args()))
