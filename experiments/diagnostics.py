"""Recompute the deployment, disruption and relay check evidence."""

import argparse
import json
from collections import Counter
from pathlib import Path
from statistics import median

from experiments.evaluate import timely
from experiments.perturb import link_threshold
from src.policy import ConfirmedPolicy


def requests(rows):
    if len(rows) != 240 or [r["rid"] for r in rows] != list(range(240)):
        raise ValueError("Expected 30 seconds at eight arrivals/s")
    if any(r["sent_s"] < 0 or r["duration_s"] < 0 for r in rows):
        raise ValueError("Negative duration")
    ok = [r for r in rows if r["outcome"] == "success"]
    return {
        "outcomes": dict(Counter(r["outcome"] for r in rows)),
        "first_delivered_s": min((r["sent_s"] + r["first_s"] for r in ok), default=None),
        "first_timely_end_s": min(
            (r["sent_s"] + r["duration_s"] for r in ok if timely(r)), default=None
        ),
        "timely_by_prefix": {str(s): sum(timely(r) for r in rows[: 8 * s]) for s in (3, 10, 30)},
    }


def startup(pair):
    if [item["cache"] for item in pair] != ["cold", "warm"] or pair[0]["image_id"] != pair[1][
        "image_id"
    ]:
        raise ValueError("Unpaired startup")
    result = {}
    for item in pair:
        required = "already present" if item["cache"] == "warm" else "Successfully pulled"
        if not any(required in line for line in item["pull"]):
            raise ValueError("Missing pull evidence")
        result[item["cache"]] = {"rollout_s": item["rollout_s"], **requests(item["rows"])}
    return result


def fixture(record):
    disturbed = record["interruption"]
    if not disturbed["replaced"]:
        raise ValueError("No replacement Pod")
    rows = disturbed["rows"]
    failures = [
        r for r in rows if r["sent_s"] >= disturbed["requested_s"] and r["outcome"] != "success"
    ]
    last_failure = max((r["sent_s"] for r in failures), default=disturbed["requested_s"])
    resumed = min(
        (r["sent_s"] for r in rows if r["sent_s"] > last_failure and r["outcome"] == "success"),
        default=None,
    )
    return {
        "startup": startup(record["startup"]),
        "interruption": dict(
            **requests(rows),
            after_last_failure_s=None if resumed is None else resumed - disturbed["requested_s"],
        ),
    }


def evaluate(directory):
    def load(name):
        return json.loads((directory / name).read_text())

    ready = fixture(load("ready.json"))
    link = load("link.json")
    if [r["delay_ms"] for r in link["delay"]] != [0, 50, 150, 300]:
        raise ValueError("Missing delay level")
    network = []
    for level in link["delay"]:
        train, healthy, limited = level["windows"]
        threshold = link_threshold(train["samples_s"])
        if [w["phase"] for w in level["windows"]] != ["calibration", "healthy", "limited"]:
            raise ValueError("Unexpected window")
        for w in (healthy, limited):
            if (
                len(w["samples_s"]) != 5
                or len(w["rows"]) != 5
                or not all(r["outcome"] == "success" for r in w["rows"])
            ):
                raise ValueError("Missing timing data")
            for name, limit in (("fixed", 0.16), ("calibrated", threshold)):
                expected = ConfirmedPolicy(threshold=limit).decide(
                    4,
                    1,
                    12,
                    median(w["samples_s"]),
                    w["gap"],
                    False,
                    fresh_count=w["fresh_count"],
                    fresh_max=w["fresh_max"],
                )
                if w[name]["threshold_s"] != limit or expected != (
                    w[name]["target"],
                    w[name]["reason"],
                ):
                    raise ValueError("Unreproducible decision")
        network.append(
            {
                "delay_ms": level["delay_ms"],
                "threshold_s": threshold,
                "healthy_s": median(healthy["samples_s"]),
                "limited_s": median(limited["samples_s"]),
                "fixed": [w["fixed"]["target"] for w in (healthy, limited)],
                "calibrated": [w["calibrated"]["target"] for w in (healthy, limited)],
            }
        )
    errors = {}
    for window in link["errors"]:
        if window["active"] or window["outstanding"] or len(window["rows"]) != 8:
            raise ValueError("Undrained relay")
        errors[window["profile"]] = dict(
            Counter(str(r.get("upstream_status", r["outcome"])) for r in window["rows"])
        )
    trace = load("controller.json")
    gaps = [r for r in trace["drop"] if r["observed"] != r["ready"]]
    if not gaps or any(r["target"] != 2 for r in trace["drop"]):
        raise ValueError("Unsafe scale-in on loss")
    if trace["restart"][-1]["ready"] != 1 or any(
        r["target"] < 2 and r["t"] < 8 for r in trace["restart"]
    ):
        raise ValueError("Unsafe recovery")
    return {
        "cold_boot": [startup(load(f"pair-{i}.json")) for i in range(3)],
        "cni_ready": ready["startup"],
        "interruption": ready["interruption"],
        "network": network,
        "errors": errors,
        "missing_scrapes": len(gaps),
        "restarted_scale_in_s": trace["restart"][-1]["t"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="published archive directory or fresh startup pair JSON")
    args = parser.parse_args()
    if args.source.is_file():
        print(json.dumps(fixture(json.loads(args.source.read_text())), indent=2, allow_nan=False))
    else:
        data = evaluate(args.source)
        (args.source / "summary.json").write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
