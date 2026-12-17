"""Recompute independent model runs and compare matched EC2 placements."""

import argparse
import json
from pathlib import Path
from statistics import mean

from experiments.fairness import evaluate as evaluate_study
from experiments.model import evaluate as evaluate_model
from experiments.p1 import comparison

RESULTS = Path(__file__).resolve().parents[1] / "results"


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def validate_topology(topology, metadata):
    zones = topology["zones"]
    source_zone = metadata["aws"]["availability_zone"]
    if (
        not topology["cross_az"]
        or zones["control"] != source_zone
        or zones["gateway"] == source_zone
    ):
        raise ValueError("Expected the control in the original zone and the gateway outside it")
    if topology["archive_sha256"] != metadata["archive_sha256"]:
        raise ValueError("Container archives differ")
    lanes = ["one-dynamic-local", "plus-dynamic-local"] + [
        f"{policy}-fixed-{queue}"
        for policy in ("adaptive", "confirmed")
        for queue in ("local", "fifo")
    ]
    required = {"runner": "study-control"}
    for lane in lanes:
        required["gw-" + lane] = "study-gateway"
        required["up-" + lane] = "study-control"
    if topology["placement"] != required:
        raise ValueError("Missing or misplaced workloads")


def matched(reference, cross, fields):
    seeds = [r["seed"] for r in reference]
    if not reference or len(set(seeds)) != len(seeds) or seeds != [r["seed"] for r in cross]:
        raise ValueError("Unpaired observations")
    data = {}
    for field in fields:
        left, right = [[r[field] for r in group] for group in (reference, cross)]
        if None in left or None in right:
            data[field] = None
            continue
        data[field] = {
            "same": mean(left),
            "cross": mean(right),
            "delta": comparison([b - a for a, b in zip(left, right, strict=True)]),
        }
    return data


def cloud(root=RESULTS):
    reference, cross = root / "paired", root / "p2" / "cross"
    topology = read(cross / "topology.json")
    validate_topology(topology, read(reference / "provenance.json"))
    groups = {}
    for batch in ("A1", "A2"):
        baseline = read(reference / batch / "manifest.json")
        manifest = read(cross / batch / "manifest.json")
        for k in ("source_sha256", "image", "environment", "seeds", "blocks", "schema", "batch"):
            if baseline[k] != manifest[k]:
                raise ValueError(f"Paired configurations differ at {batch}/{k}")
        # Rebuild both sides. Neither report text nor cached means are inputs.
        same = evaluate_study(reference / batch)
        other = evaluate_study(cross / batch)
        groups[batch] = other
        report = {}
        for scenario, group in same["results"].items():
            new = other["results"][scenario]
            lanes = {}
            for strategy, rows in group["runs"].items():
                lanes[strategy] = matched(
                    rows,
                    new["runs"][strategy],
                    ("timely_pct", "p95_s", "pod_s", "rejected", "goodput", "lag_p95_ms"),
                )
            report[scenario] = {"lanes": lanes}
            if batch == "A2":
                report[scenario]["step"] = matched(
                    group["replay"], new["replay"], ("extra_timely", "per100", "extra_pod_s")
                )
        groups[batch + "_contrast"] = report
    return groups


def rebuild(root=RESULTS):
    p2 = root / "p2"
    outputs = {}
    for name, repeat in (("model", False), ("repeat", True)):
        raw = read(p2 / name / "trials.json")
        if raw.get("concurrent_warmup", False) is not repeat:
            raise ValueError("Incorrect warm-up cohort")
        outputs[p2 / name / "summary.json"] = evaluate_model(raw)
    az = cloud(root)
    for batch in ("A1", "A2"):
        outputs[p2 / "cross" / batch / "summary.json"] = az.pop(batch)
    outputs[p2 / "comparison.json"] = az
    return outputs


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    for path, data in rebuild().items():
        if args.save:
            path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
        elif read(path) != data:
            raise ValueError(f"Summary mismatch: {path}")
        print(path.relative_to(RESULTS), "saved" if args.save else "verified")
