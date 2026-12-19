"""Validate the factorial archive and compute within-seed contrasts."""

import argparse
import hashlib
import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from statistics import mean

from experiments.analyze import percentile
from experiments.evaluate import metrics, read, replay_effect, timely
from src.lab import WORKLOADS
from src.study import BLOCKS, SEEDS

FIELDS = (
    "timely_pct",
    "goodput",
    "p95_s",
    "over10",
    "rejected",
    "pod_s",
    "old_wait_p95_s",
    "first_inversions",
    "dispatch_inversions",
)


def inversions(rows, when):
    """For each arrival count later arrivals observed before it, ignoring ties."""
    times = [when(r) for r in sorted(rows, key=lambda r: r["arrival_order"])]
    if all(a <= b for a, b in zip(times, times[1:])):
        return 0
    # A Fenwick tree holds counts of later arrivals by timestamp rank.
    # Query ranks strictly below the current one so ties never count.
    rank = {t: i for i, t in enumerate(sorted(set(times)), 1)}
    tree = [0] * (len(rank) + 1)
    total = 0
    for t in reversed(times):
        i = rank[t] - 1
        while i:
            total += tree[i]
            i -= i & -i
        i = rank[t]
        while i < len(tree):
            tree[i] += 1
            i += i & -i
    return total


def describe(t):
    base = metrics(t)
    rows, samples = t["rows"], t["samples"]
    n = len(rows)
    if sorted(r["arrival_order"] for r in rows) != list(range(1, n + 1)):
        raise ValueError("Invalid ingress sequence")
    assigned = [r for r in rows if r["pod"] is not None]
    if sorted(r["dispatch_order"] for r in assigned) != list(range(len(assigned))):
        raise ValueError("Duplicate or missing dispatch")
    for r in rows:
        if t["admission"] == "fixed" and r["admission_limit"] != 68:
            raise ValueError("Inconsistent fixed admission")
        if r["outcome"] == "success" and not (
            r["end_event"]
            and r["chunks"] == list(range(5))
            and r["arrived_s"]
            <= r["assigned_s"]
            <= r["arrived_s"] + r["first_s"]
            <= r["arrived_s"] + r["duration_s"]
        ):
            raise ValueError("Invalid completed stream")
    for s in samples:
        if s["budget"] != (68 if t["admission"] == "fixed" else 64 + 4 * s["ready"]):
            raise ValueError("Inconsistent sampled budget")
        if s["ingress"] + sum(s["reserved"].values()) != s["outstanding"]:
            raise ValueError("Inconsistent ledger")
        if t["routing"] == "fifo" and max(s["reserved"].values(), default=0) > 4:
            raise ValueError("Slot limit exceeded")
    dispatch = inversions(assigned, lambda r: r["dispatch_order"])
    if dispatch and t["routing"] == "fifo":
        raise ValueError("FIFO bypass")
    ok = [r for r in rows if r["outcome"] == "success"]
    decision = next((s["t"] for s in samples if s["target"] > s["desired"]), None)
    # A fixed cutoff is defined even in runs with no scaling action.
    cutoff = WORKLOADS[t["scenario"]][0][1]

    def cohort(at):
        waiting = [
            r
            for r in rows
            if r["outcome"] not in ("queue_full", "no_ready")
            and r["arrived_s"] < at
            and r["arrived_s"] + (r["first_s"] if r["first_s"] is not None else r["duration_s"])
            > at
        ]
        return {
            "n": len(waiting),
            "failed": sum(r["outcome"] != "success" for r in waiting),
            "p95_s": percentile([r["first_s"] for r in waiting if r["outcome"] == "success"], 95),
        }

    # Include admitted FIFO requests still waiting at cutoff, even if they time out.
    before = cohort(cutoff)

    def arrival_first(r):
        return r["arrived_s"] + r["first_s"]

    startup = None
    if decision is not None:
        initial = set(samples[0]["ready_pods"])
        new = [r for r in assigned if r["pod"] not in initial and r["assigned_s"] >= decision]
        ready = next(
            (s["t"] for s in samples if s["t"] >= decision and set(s["ready_pods"]) - initial), None
        )
        startup = {
            "decision_s": decision,
            "ready_s": ready,
            "first_assignment_s": min((r["assigned_s"] for r in new), default=None),
            "first_timely_end_s": min(
                (r["arrived_s"] + r["duration_s"] for r in new if timely(r)), default=None
            ),
            "old": cohort(decision),
        }
    return {
        "seed": t["seed"],
        "offered": n,
        "outcomes": base["outcomes"],
        "timely": base["timely"],
        "timely_pct": 100 * base["slo_fraction"],
        "goodput": base["slo_goodput"],
        "p50_s": percentile([r["first_s"] for r in ok], 50),
        "p95_s": percentile([r["first_s"] for r in ok], 95),
        "p99_s": percentile([r["first_s"] for r in ok], 99),
        "over10": sum(r["first_s"] > 10 for r in ok),
        "rejected": base["outcomes"]["queue_full"],
        "pod_s": base["scheduled_seconds"],
        "old_at_cutoff": before,
        "old_wait_p95_s": before["p95_s"],
        "first_inversions": inversions(ok, arrival_first),
        "dispatch_inversions": dispatch,
        "lag_p95_ms": base["lag_p95_ms"],
        "incomplete_scrapes": base["incomplete_scrapes"],
        "startup": startup,
        "peak_ready": base["max_ready"],
    }


def contrasts(groups):
    pairs = {}
    for a, left in groups.items():
        for b, right in groups.items():
            if a >= b or sum(x != y for x, y in zip(a.split("-"), b.split("-"))) != 1:
                continue
            if [v["seed"] for v in left] != [v["seed"] for v in right]:
                raise ValueError("Unpaired seeds")
            pairs[f"{b} minus {a}"] = {
                field: [
                    None if x[field] is None or y[field] is None else y[field] - x[field]
                    for x, y in zip(left, right)
                ]
                for field in FIELDS
            }
    return pairs


def evaluate(folder, *, partial=False):
    if (folder / "interrupted").exists():
        raise ValueError("Interrupted run, not eligible for evaluation")
    manifest = json.loads((folder / "manifest.json").read_text())
    batch, seeds = manifest["batch"], manifest["seeds"]
    if manifest["schema"] != 2 or batch not in BLOCKS or not seeds or len(seeds) != len(set(seeds)):
        raise ValueError("Invalid study manifest")
    if not partial and (batch not in SEEDS or seeds != list(SEEDS[batch])):
        raise ValueError("Expected full predeclared seeds")
    if manifest["blocks"] != [
        {"scenario": s, "cases": [asdict(c) for c in cases]} for s, cases in BLOCKS[batch]
    ]:
        raise ValueError("Wrong study design")
    checks = json.loads((folder / "checksums.json").read_text())
    expected = {
        f"{s}-{seed}-{c.lane}.json.gz"
        for s, cases in BLOCKS[batch]
        for c in cases
        for seed in seeds
    }
    if set(checks) != expected or {p.name for p in folder.glob("*.json.gz")} != expected:
        raise ValueError("Incomplete or unexpected archive")
    results = {}
    outcomes = Counter()
    for scenario, cases in BLOCKS[batch]:
        groups = {case.lane: [] for case in cases}
        replay = []
        for seed in seeds:
            by_policy = {}
            for case in cases:
                path = folder / f"{scenario}-{seed}-{case.lane}.json.gz"
                if hashlib.sha256(path.read_bytes()).hexdigest() != checks[path.name]:
                    raise ValueError(f"Checksum mismatch: {path.name}")
                t = read(path)
                identity = dict(
                    schema=2, scenario=scenario, seed=seed, lane=case.lane, **asdict(case)
                )
                if any(t.get(k) != v for k, v in identity.items()):
                    raise ValueError(f"Wrong trial: {path.name}")
                stats = describe(t)
                groups[case.lane].append(stats)
                outcomes.update(stats["outcomes"])
                if batch == "A2":
                    by_policy[case.strategy] = t["rows"], stats
            if batch == "A2":
                step, meta = by_policy["plus"]
                control, base = by_policy["one"]
                time = meta["startup"]["decision_s"]
                gain = replay_effect(control, step, time)
                replay.append(
                    {
                        "seed": seed,
                        "extra_timely": gain,
                        "extra_pod_s": meta["pod_s"] - base["pod_s"],
                        "per100": 100 * gain / sum(r["scheduled_s"] >= time for r in step),
                    }
                )
        results[scenario] = {"runs": groups, "paired": contrasts(groups), "replay": replay}
    matched = {}
    if batch == "L2":
        for lane, left in results["mixed"]["runs"].items():
            right = results["unrecovered"]["runs"][lane]
            matched[lane] = {
                field: [
                    None if x[field] is None or y[field] is None else x[field] - y[field]
                    for x, y in zip(left, right)
                ]
                for field in FIELDS
            }
    return {
        "batch": batch,
        "environment": manifest["environment"],
        "seeds": seeds,
        "trials": len(expected),
        "outcomes": outcomes,
        "results": results,
        "recovery_minus_unrecovered": matched,
    }


def report(data):
    print(data["batch"], data["trials"], data["outcomes"])
    print("Scenario / lane                     timely %   p95 s   >10 s   rejected   Pod-s")
    for scenario, g in data["results"].items():
        for lane, rows in g["runs"].items():

            def cell(k, rows=rows):
                vs = [r[k] for r in rows]
                return "      NA" if None in vs else f"{mean(vs):8.2f}"

            print(
                f"{scenario:12} {lane:24}",
                *(cell(k) for k in ("timely_pct", "p95_s", "over10", "rejected", "pod_s")),
            )
        if g["replay"]:
            print("Paired gains", [r["extra_timely"] for r in g["replay"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--partial", action="store_true", help="Allow a pilot seed selection")
    args = parser.parse_args()
    summary = evaluate(args.folder, partial=args.partial)
    report(summary)
    if args.output:
        args.output.write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")
