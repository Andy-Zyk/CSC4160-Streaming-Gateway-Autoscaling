"""Run paired factorial blocks. The simulator schedule stays outside the policy."""

import argparse
import asyncio
import hashlib
import json
import os
import random
import time
from dataclasses import asdict, dataclass
from itertools import product
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, TCPConnector

from src.cluster import Cluster
from src.dispatch import Dispatcher
from src.lab import trial


@dataclass(frozen=True)
class Case:
    strategy: str
    admission: str
    routing: str

    @property
    def lane(self):
        return f"{self.strategy}-{self.admission}-{self.routing}"


CASES = tuple(
    Case(*c) for c in product(("adaptive", "confirmed"), ("fixed", "dynamic"), ("local", "fifo"))
)
FIXED = tuple(c for c in CASES if c.admission == "fixed")
STEP = (Case("one", "dynamic", "local"), Case("plus", "dynamic", "local"))
# Each item is one concurrent block, with its own independent deployments.
BLOCKS = {
    "D": (("persistent", CASES),),
    "L1": (("mixed", CASES), ("persistent", CASES)),
    "L2": (("mixed", FIXED), ("unrecovered", FIXED)),
    "A1": (("mixed", FIXED), ("persistent", FIXED)),
    "A2": (("burst", STEP), ("limited", STEP)),
    "recovery": (("mixed", FIXED),),
    "limited": (("persistent", FIXED),),
    "burst": (("burst", FIXED),),
}
SEEDS = {
    "L1": range(4501, 4506),
    "L2": range(4511, 4516),
    "A1": range(4501, 4506),
    "A2": range(4161, 4166),
    "D": (4500,),
}


def _sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fingerprint():
    return {
        p.name: _sha256(p)
        for p in sorted(Path(__file__).parent.glob("*.py"))
    }


async def run(args, stop=None):
    if args.seeds is not None and len(set(args.seeds)) != len(args.seeds):
        raise ValueError("Duplicate seeds")
    seeds = list(args.seeds or SEEDS.get(args.batch, (4700,)))
    blocks = BLOCKS[args.batch]
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    manifest = {
        "schema": 2,
        "batch": args.batch,
        "seeds": seeds,
        "run_id": out.name,
        "source_sha256": fingerprint(),
        "image": os.getenv("STUDY_IMAGE"),
        "environment": os.getenv("STUDY_ENV", "local-k3s"),
        "blocks": [{"scenario": sc, "cases": [asdict(c) for c in cases]} for sc, cases in blocks],
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    async with ClientSession(
        connector=TCPConnector(limit=0), timeout=ClientTimeout(total=20)
    ) as session:
        cluster = Cluster(session)
        for seed in seeds:
            rng = random.Random(seed)
            plan = list(blocks)
            rng.shuffle(plan)
            for scenario, cases in plan:
                await asyncio.sleep(4.1)
                bar = asyncio.Barrier(len(cases))
                shuffled = list(cases)
                rng.shuffle(shuffled)
                print("BLOCK", scenario, seed, flush=True)
                async with asyncio.TaskGroup() as group:
                    for case in shuffled:

                        def publish(sample, lane=case.lane, scenario=scenario, seed=seed):
                            if args.live:
                                print(
                                    json.dumps(
                                        dict(
                                            lane=lane,
                                            scenario=scenario,
                                            seed=seed,
                                            wall=time.time(),
                                            **sample,
                                        )
                                    ),
                                    flush=True,
                                )

                        group.create_task(
                            trial(
                                cluster,
                                case.lane,
                                scenario,
                                seed,
                                out,
                                bar,
                                dispatch=Dispatcher(case.admission, case.routing),
                                strategy=case.strategy,
                                on_sample=publish,
                                stop=stop,
                            )
                        )
                if stop and stop.is_set():
                    (out / "interrupted").touch()
                    return
    hashes = {
        p.name: _sha256(p) for p in sorted(out.glob("*.json.gz"))
    }
    (out / "checksums.json").write_text(json.dumps(hashes, indent=2) + "\n")


async def demo(args):
    """The host can stop arrivals, but never disconnect accepted requests."""
    stop = asyncio.Event()
    task = asyncio.create_task(run(args, stop))
    while not task.done():
        if args.output.with_suffix(".stop").exists():
            stop.set()
            break
        await asyncio.sleep(0.2)
    await task


if __name__ == "__main__":
    import fcntl  # The study runner is a Linux Pod.

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", choices=BLOCKS)
    parser.add_argument("--seeds", nargs="+", type=int)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    with open("/tmp/queue-study.lock", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("A study is already running in this namespace")
        asyncio.run(demo(args) if args.live else run(args))
