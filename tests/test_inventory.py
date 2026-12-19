import json
from pathlib import Path

import pytest

from experiments.benchmark import arrivals, verify_smoke
from experiments.evaluate import metrics, read
from experiments.release import summarize_trials
from experiments.verify import verify_windows

WINDOWS = Path(__file__).resolve().parents[1] / "results/windows/persistent"


@pytest.mark.parametrize("stage", ["client", "gateway-0", "upstream"])
def test_smoke_checks_the_whole_path(tmp_path, stage):
    rows = [
        {"rid": str(i), "outcome": "success", "chunk_gaps_s": [0.04] * 4}
        for i in range(len(arrivals("steady", 1234)))
    ]
    for name in ("client", "gateway-0", "upstream"):
        (tmp_path / f"{name}.jsonl").write_text("\n".join(map(json.dumps, rows)))
    verify_smoke(tmp_path)
    rows[-1]["rid"] = rows[0]["rid"]
    (tmp_path / f"{stage}.jsonl").write_text("\n".join(map(json.dumps, rows)))
    with pytest.raises(ValueError, match=stage):
        verify_smoke(tmp_path)


def test_single_pass_inventory_counts_concurrent_lanes_once():
    def trials():
        for seed, seconds in [(2, 9), (2, 3), (1, 2)]:
            yield {
                "seed": seed,
                "elapsed_s": seconds,
                "scenario": "mixed",
                "rows": [
                    {"outcome": "success", "first_s": 0.5},
                    {"outcome": "truncated"},
                ],
            }

    result = summarize_trials(trials(), cloud=True)
    assert result["trials"] == 3 and result["requests"] == 6
    assert result["seeds"] == [1, 2]
    assert result["ec2_workload_only"]["measured_workload_s"] == 11
    assert result["ec2_workload_only"]["timely"] == 3
    with pytest.raises(ValueError, match="Missing measurements"):
        summarize_trials(iter(()))


def test_loopback_manifest_and_missing_lane_fail_closed(tmp_path):
    folder = tmp_path / "persistent"
    folder.mkdir()
    manifest = json.loads((WINDOWS / "manifest.json").read_text())
    path = folder / "manifest.json"
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="Missing or extra"):
        verify_windows(folder)
    manifest["seeds"][0] = 4302
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="design"):
        verify_windows(folder)


@pytest.mark.parametrize("fault", ["late_first", "reversed", "nonfinite", "past_end"])
def test_invalid_loopback_timing_is_rejected(fault):
    trial = read(WINDOWS / "persistent-4301-confirmed.json.gz")
    samples = trial["samples"]
    if fault == "late_first":
        row = next(r for r in trial["rows"] if r["outcome"] == "success")
        row["first_s"] = row["duration_s"] + 0.1
    elif fault == "reversed":
        samples[1]["t"] = samples[0]["t"]
    elif fault == "nonfinite":
        samples[1]["t"] = float("nan")
    else:
        samples[-1]["t"] = trial["elapsed_s"] + 1
    with pytest.raises(ValueError, match="Invalid"):
        metrics(trial)
