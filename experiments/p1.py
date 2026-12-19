"""Rebuild the P1 figures and seed-level comparisons from compressed client trials."""

import argparse
import hashlib
import json
import random
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from statistics import mean

from experiments.evaluate import read, replay_effect
from experiments.fairness import describe
from src.lab import WORKLOADS
from src.p1 import SEEDS, VARIANTS, design, register


def interval(differences):
    """Seed-paired percentile bootstrap, not a bootstrap over individual requests."""
    n = len(differences)
    if n < 2:
        return None
    rng = random.Random(4160)
    draws = sorted(sum(rng.choices(differences, k=n)) / n for _ in range(10000))
    return [round(draws[249], 4), round(draws[9749], 4)]


def comparison(xs):
    return {"values": xs, "mean": mean(xs), "span": [min(xs), max(xs)], "ci95": interval(xs)}


def verify_inputs(folder):
    register()
    config = json.loads((folder / "manifest.json").read_text())
    batch = config["batch"]
    blocks = design(batch)
    definitions = [[asdict(c) for c in block] for block in blocks]
    workloads = {c.scenario: WORKLOADS[c.scenario] for block in blocks for c in block}
    if (
        config["schema"] != 1
        or config["seeds"] != list(SEEDS[batch])
        or config["blocks"] != definitions
        or config["routing"] != "fifo"
        or config["admission"] != "fixed"
        or config["workloads"] != json.loads(json.dumps(workloads))
    ):
        raise ValueError("Unexpected study design")
    hashes = json.loads((folder / "checksums.json").read_text())
    files = {
        f"{c.scenario}-{seed}-{c.lane}.json.gz": (c, seed)
        for block in blocks
        for c in block
        for seed in SEEDS[batch]
    }
    if set(files) != set(hashes) or set(files) != {p.name for p in folder.glob("*.json.gz")}:
        raise ValueError("Incomplete or unexpected trials")
    for name, (cell, seed) in files.items():
        path = folder / name
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != hashes[name]:
                raise ValueError(f"Bad digest: {name}")
        trial = read(path)
        if not all(
            trial[k] == v
            for k, v in dict(
                schema=2, seed=seed, routing="fifo", admission="fixed", **asdict(cell)
            ).items()
        ):
            raise ValueError(f"Wrong metadata: {name}")
        yield batch, trial


def step(control, treatment, delta_pods):
    samples = treatment["samples"]
    decision = next((s["t"] for s in samples if s["target"] == 2), None)
    if decision is None:
        raise ValueError("Missing scale request")
    eligible = sum(row["scheduled_s"] >= decision for row in treatment["rows"])
    if decision < 4 or not eligible or any(s["ready"] != 1 for s in control["samples"]):
        raise ValueError("Invalid step control")
    extra = replay_effect(control["rows"], treatment["rows"], decision)
    new_ready = next((s["t"] for s in samples if s["ready"] == 2), None)
    return {
        "seed": treatment["seed"],
        "decision_s": decision,
        "eligible": eligible,
        "extra": extra,
        "gain_per100": 100 * extra / eligible,
        "extra_pod_s": delta_pods,
        "ready_lag_s": None if new_ready is None else new_ready - decision,
    }


def evaluate(folder):
    grouped = {}
    outcomes = Counter()
    count = 0
    for batch, trial in verify_inputs(folder):
        stat = describe(trial)
        stat["actions"] = dict(
            Counter(
                s["reason"] for s in trial["samples"] if s["reason"] not in ("observe", "steady")
            )
        )
        count += 1
        outcomes.update(stat["outcomes"])
        grouped.setdefault(trial["scenario"], {}).setdefault(trial["strategy"], []).append(
            (trial, stat)
        )
    result = {}
    for scenario, lanes in grouped.items():
        stats = {key: [s for _, s in series] for key, series in lanes.items()}
        if "plus" in lanes:
            pairs = [
                step(a, b, y["pod_s"] - x["pod_s"])
                for (a, x), (b, y) in zip(lanes["one"], lanes["plus"], strict=True)
            ]
            result[scenario] = {
                "runs": stats,
                "pairs": pairs,
                "gain": comparison([p["gain_per100"] for p in pairs]),
                "allocation": comparison([p["extra_pod_s"] for p in pairs]),
            }
        else:
            deltas = {}
            for policy in VARIANTS:
                if policy == "age":
                    continue
                pairs = list(zip(stats["age"], stats[policy], strict=True))
                deltas[policy] = {
                    key: comparison([a[key] - b[key] for a, b in pairs])
                    for key in ("timely_pct", "pod_s", "rejected", "over10")
                }
            result[scenario] = {"runs": stats, "age_minus": deltas}
    return {"batch": batch, "trials": count, "outcomes": outcomes, "results": result}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    data = evaluate(args.folder)
    print(data["batch"], data["trials"], data["outcomes"])
    for name, row in data["results"].items():
        if "gain" in row:
            print(name, round(row["gain"]["mean"], 2), round(row["allocation"]["mean"], 2))
        else:
            for lane, runs in row["runs"].items():
                print(
                    name,
                    lane,
                    *(
                        round(mean(r[k] for r in runs), 2)
                        for k in ("timely_pct", "pod_s", "rejected", "over10")
                    ),
                    sum((Counter(r["actions"]) for r in runs), Counter()),
                )
    if args.save:
        (args.folder / "summary.json").write_text(
            json.dumps(data, indent=2, allow_nan=False) + "\n"
        )
