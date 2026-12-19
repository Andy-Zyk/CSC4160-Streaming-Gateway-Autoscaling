"""P1 experiment definitions and an isolated, bounded K3s study driver."""

import argparse
import asyncio
import hashlib
import json
import os
import random
from dataclasses import asdict, dataclass
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, TCPConnector

from src.cluster import Cluster
from src.dispatch import Dispatcher
from src.lab import WORKLOADS, trial
from src.study import fingerprint

RATES = (5, 10, 15, 20, 30, 40, 60)
CAPACITIES = (2, 4, 8, 16, 64)
LANES = tuple(f"slot-{i:02}" for i in range(2 * len(RATES)))
SEEDS = {
    "pilot": (4600,),
    "surface": tuple(range(4601, 4606)),
    "focus": tuple(range(4901, 4911)),
    "probe": tuple(range(4801, 4806)),
    "tune": (4800,),
}
PROBES = {
    "partial": [("limited", 8, 10), ("partial", 22, 16)],
    "capped": [("limited", 8, 10), ("capped", 22, 16)],
    "relief": [("limited", 8, 10), ("healthy", 14, 24)],
}
VARIANTS = ("confirmed", "age", "noage", "nofeedback")


@dataclass(frozen=True)
class Cell:
    scenario: str
    strategy: str
    lane: str


def design(batch):
    if batch not in SEEDS:
        raise ValueError(batch)
    if batch == "focus":
        # Follow-up selected after seeing the sweep. Retain the original slot IDs.
        return [[Cell("grid-30-8", key, LANES[8 + i]) for i, key in enumerate(("one", "plus"))]]
    if batch in ("probe", "tune"):
        return [
            [
                Cell(scenario, policy, LANES[i])
                for i, (scenario, policy) in enumerate((s, p) for s in PROBES for p in VARIANTS)
            ]
        ]
    pilot = batch == "pilot"
    rates = (5, 30, 60) if pilot else RATES
    capacities = (2, 8, 64) if pilot else CAPACITIES
    return [
        [
            Cell(f"grid-{rate}-{capacity}", strategy, LANES[2 * index + side])
            for index, rate in enumerate(rates)
            for side, strategy in enumerate(("one", "plus"))
        ]
        for capacity in capacities
    ]


def register():
    WORKLOADS.update(PROBES)
    for capacity in CAPACITIES:
        profile = f"slots-{capacity}"
        for rate in RATES:
            WORKLOADS[f"grid-{rate}-{capacity}"] = [(profile, 4, 5), (profile, 12, rate)]


async def run(batch, output):
    register()
    blocks = design(batch)
    output.mkdir(parents=True, exist_ok=False)
    manifest = {
        "batch": batch,
        "schema": 1,
        "image": os.environ["STUDY_IMAGE"],
        "source_sha256": fingerprint(),
        "seeds": SEEDS[batch],
        "blocks": [[asdict(c) for c in block] for block in blocks],
        "workloads": {c.scenario: WORKLOADS[c.scenario] for block in blocks for c in block},
        "admission": "fixed",
        "routing": "fifo",
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    async with ClientSession(
        connector=TCPConnector(limit=0), timeout=ClientTimeout(total=20)
    ) as session:
        cluster = Cluster(session)
        if cluster.namespace != "p1-study":
            raise RuntimeError("P1 requires the p1-study namespace")
        for seed in SEEDS[batch]:
            rng = random.Random(seed)
            for block in rng.sample(blocks, len(blocks)):
                print("Starting", seed, block[0].scenario, flush=True)
                await asyncio.sleep(4.1)
                barrier = asyncio.Barrier(len(block))
                async with asyncio.TaskGroup() as tasks:
                    for cell in rng.sample(block, len(block)):
                        tasks.create_task(
                            trial(
                                cluster,
                                cell.lane,
                                cell.scenario,
                                seed,
                                output,
                                barrier,
                                dispatch=Dispatcher("fixed", "fifo"),
                                strategy=cell.strategy,
                            )
                        )
    hashes = {}
    for p in sorted(output.glob("*.json.gz")):
        with p.open("rb") as stream:
            hashes[p.name] = hashlib.file_digest(stream, "sha256").hexdigest()
    (output / "checksums.json").write_text(json.dumps(hashes, indent=2) + "\n")


if __name__ == "__main__":
    import fcntl

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", choices=SEEDS)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with open("/tmp/p1.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        asyncio.run(run(args.batch, args.output))
