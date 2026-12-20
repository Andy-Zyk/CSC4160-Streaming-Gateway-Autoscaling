"""Rebuild the submission inventory without cloud access or media dependencies."""

import argparse
import hashlib
import json
from collections import defaultdict
from pathlib import Path

from experiments.console import RECORDINGS, replay
from experiments.evaluate import read, timely
from experiments.fairness import evaluate

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = RECORDINGS.parent
INDEX = PACKAGE / "evidence.json"
# Only named study directories count. Exclude diagnostics, pilots and live demonstrations.
STUDIES = (
    "formal",
    "replication",
    "validation",
    "windows/mixed",
    "windows/persistent",
    "paired/L1",
    "paired/L2",
    "paired/A1",
    "paired/A2",
    "p1/surface",
    "p1/probe",
    "p1/focus",
    "p2/cross/A1",
    "p2/cross/A2",
    "p2/model",
    "p2/repeat",
)


def estimate(blocks, count):
    """Both EC2 instances run for the longest lane in each concurrent block."""
    seconds = sum(max(times) for times in blocks)
    usd = seconds / 3600 * 2 * (0.0418 + 0.005 + 20 * 0.08 / 720)
    return {
        "measured_workload_s": round(seconds, 3),
        "timely": count,
        "modeled_window_usd": round(usd, 6),
        "modeled_usd_per_1000_timely": round(usd * 1000 / count, 6) if count else None,
    }


def summarize_trials(trials, *, cloud=False):
    """Keep only counts and durations as each trial is decompressed."""
    seeds = set()
    blocks = defaultdict(list)
    requests = count = total = 0
    for trial in trials:
        total += 1
        seeds.add(trial["seed"])
        requests += len(trial["rows"])
        if cloud:
            blocks[trial["scenario"], trial["seed"]].append(trial["elapsed_s"])
            count += sum(map(timely, trial["rows"]))
    if not total:
        raise ValueError("Missing measurements")
    row = {"trials": total, "requests": requests, "seeds": sorted(seeds)}
    if cloud:
        row["ec2_workload_only"] = estimate(blocks.values(), count)
    return row


MEDIA = ("124090902_Final_Report.pdf", "124090902_Demo.mp4", "124090902_Demo.srt")


def inventory(media_dir=None):
    groups = {}
    for name in STUDIES:
        folder = ROOT / "results" / name
        if name in ("p2/model", "p2/repeat"):
            trials = json.loads((folder / "trials.json").read_text())["runs"]
        else:
            trials = (read(p) for p in sorted(folder.glob("*.json.gz")))
        try:
            groups[name] = summarize_trials(trials, cloud=name.startswith(("paired/A", "p2/cross/")))
        except ValueError as exc:
            raise ValueError(f"Invalid study {name}: {exc}") from exc

    recordings = {}
    for preset in ("limited", "recovery", "drain"):
        data = replay(preset)
        if data["status"] != "Complete":
            raise ValueError(f"Incomplete video recording: {preset}")
        if preset == "drain":
            recordings[preset] = data["events"][-1]
            continue
        result = evaluate(RECORDINGS / preset, partial=True)
        groups_by_lane = next(iter(result["results"].values()))["runs"]
        finals = {}
        for event in data["events"]:
            if not event.get("final"):
                continue
            counts = {
                k: event[k] for k in ("offered", "completed", "timely", "rejected")
            }
            (stats,) = groups_by_lane[event["lane"]]
            if counts != {
                "offered": stats["offered"],
                "completed": stats["outcomes"]["success"],
                "timely": stats["timely"],
                "rejected": stats["rejected"],
            }:
                raise ValueError("Replay disagrees with trial summary")
            finals[event["lane"]] = counts
        recordings[preset] = finals
    files = {"recordings/drain.jsonl": RECORDINGS / "drain.jsonl"}
    if media_dir is not None:
        files.update({name: media_dir / name for name in MEDIA})
    hashes = {}
    for name, path in files.items():
        content = path.read_bytes()
        if name.endswith((".srt", ".jsonl")):
            content = content.replace(b"\r\n", b"\n")
        hashes[name] = hashlib.sha256(content).hexdigest()
    return {
        "totals": {
            k: sum(r[k] for r in groups.values()) for k in ("trials", "requests")
        },
        "studies": groups,
        "video_excluded_from_totals": recordings,
        "sha256_lf_text": hashes,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--media-dir", type=Path, help="Include external PDF, MP4 and SRT hashes")
    print(json.dumps(inventory(parser.parse_args().media_dir), indent=2))
