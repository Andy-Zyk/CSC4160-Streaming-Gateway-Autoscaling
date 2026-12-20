"""Offline verification of every published summary and its named inputs."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from experiments.diagnostics import evaluate as diagnostics
from experiments.evaluate import evaluate as evaluate_trials
from experiments.evaluate import read
from experiments.fairness import evaluate
from experiments.p1 import evaluate as evaluate_p1
from experiments.p2 import rebuild
from experiments.p2_explorer import render
from experiments.release import INDEX, MEDIA, inventory

ROOT = Path(__file__).resolve().parents[1]


def check(path, actual):
    expected = json.loads(path.read_text())
    if actual != expected:
        raise ValueError(f"Cannot reproduce {path}")


def verify_windows(folder):
    """The two loopback workloads must retain exactly the published paired design."""
    scenario = folder.name
    seeds = list(range(4301, 4306))
    lanes = ["guard", "adaptive", "confirmed"]
    manifest = json.loads((folder / "manifest.json").read_text())
    if (
        manifest.get("backend") != "loopback-prestarted"
        or manifest.get("platform") != "win32"
        or manifest.get("scenarios") != [scenario]
        or manifest.get("seeds") != seeds
        or manifest.get("lanes") != lanes
    ):
        raise ValueError(f"Unexpected Windows trial design in {folder}")
    expected = {f"{scenario}-{seed}-{lane}.json.gz" for seed in seeds for lane in lanes}
    if expected != {p.name for p in folder.glob("*.json.gz")}:
        raise ValueError(f"Missing or extra Windows trial in {folder}")
    return evaluate_trials(folder, seeds, [scenario], lanes)[scenario]["runs"]


def reproduce(media_dir=None):
    results = ROOT / "results"
    with tempfile.TemporaryDirectory() as tmp:
        for name in ("formal", "replication", "validation"):
            target = Path(tmp) / f"{name}.json"
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "experiments.evaluate",
                    "--input",
                    str(results / name),
                    "--output",
                    str(target),
                ],
                cwd=ROOT,
                check=True,
                stdout=subprocess.DEVNULL,
                env=dict(os.environ, FOLLOWUP=str(int(name == "replication"))),
            )
            check(results / target.name, json.loads(target.read_text()))
            print("Verified", name, flush=True)
    for scenario in ("mixed", "persistent"):
        runs = verify_windows(results / "windows" / scenario)
        print("Verified Windows", scenario, sum(map(len, runs.values())), flush=True)
    studies = results / "paired"
    fingerprint = None
    for batch in ("L1", "L2", "A1", "A2"):
        folder = studies / batch
        result = evaluate(folder)
        check(folder / "summary.json", result)
        expected = "aws" if batch.startswith("A") else "local-k3s"
        manifest = json.loads((folder / "manifest.json").read_text())
        if result["environment"] != expected:
            raise ValueError(f"Unexpected backend in {folder}")
        identity = manifest["source_sha256"], manifest["image"]
        if fingerprint and fingerprint != identity:
            raise ValueError("Mixed source or image across study batches")
        fingerprint = identity
        print("Verified", batch, result["trials"], sum(result["outcomes"].values()), flush=True)
    for p in (studies / "L2").glob("mixed-*.json.gz"):
        a, b = (
            read(p.with_name(p.name.replace("mixed-", key + "-")))
            for key in ("mixed", "unrecovered")
        )

        def arrivals(t):
            return [(r["rid"], r["scheduled_s"], r["cancel_requested"]) for r in t["rows"]]

        if arrivals(a) != arrivals(b) or a["switches"][0]["profile"] == b["switches"][0]["profile"]:
            raise ValueError(f"Bad recovery pair {p.name}")
    for name in ("surface", "probe", "focus"):
        folder = results / "p1" / name
        rebuilt = evaluate_p1(folder)
        check(folder / "summary.json", rebuilt)
        print("Verified", name, rebuilt["trials"], sum(rebuilt["outcomes"].values()), flush=True)
    folder = results / "p1" / "diagnostics"
    check(folder / "summary.json", diagnostics(folder))
    p2 = rebuild(results)
    for path, data in p2.items():
        check(path, data)
        print("Verified", path.relative_to(ROOT), flush=True)
    if (results / "p2/explorer.html").read_text(encoding="utf-8") != render(results, p2):
        raise ValueError("The offline P2 explorer has drifted from the measurements")
    expected = json.loads(INDEX.read_text(encoding="utf-8"))
    if media_dir is None:
        missing = set(MEDIA) - expected["sha256_lf_text"].keys()
        if missing:
            raise ValueError(f"Missing external media hashes in {INDEX}: {sorted(missing)}")
        for name in MEDIA:
            expected["sha256_lf_text"].pop(name)
        print("External media skipped. Use --media-dir to verify the PDF, MP4 and SRT.")
    if inventory(media_dir) != expected:
        raise ValueError(f"Cannot reproduce {INDEX}")
    if media_dir is not None:
        print("Verified external PDF, MP4 and SRT.")
    print("Verified recordings, seed groups and workload estimates.")
    print("All summaries match. Recovery pairs use identical arrivals.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--media-dir", type=Path, help="Directory containing the final PDF, MP4 and SRT")
    reproduce(parser.parse_args().media_dir)
