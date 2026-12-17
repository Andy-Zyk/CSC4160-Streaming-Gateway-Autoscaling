import json
import subprocess
import sys
from pathlib import Path

import pytest

from experiments.diagnostics import evaluate as diagnose
from experiments.diagnostics import startup
from experiments.p1 import interval, step, verify_inputs
from experiments.perturb import link_threshold
from src.lab import trace
from src.p1 import SEEDS, design, register

ARCHIVE = Path(__file__).resolve().parents[1] / "results" / "p1"


@pytest.mark.parametrize(
    "batch,n", [("pilot", 18), ("surface", 350), ("probe", 60), ("focus", 20), ("tune", 12)]
)
def test_design(batch, n):
    keys = [
        (seed, c.scenario, c.lane)
        for seed in SEEDS[batch]
        for group in design(batch)
        for c in group
    ]
    assert len(keys) == len(set(keys)) == n
    for group in design(batch):
        assert len({c.lane for c in group}) == len(group)


def test_probe_only_changes_upstream_profile():
    register()
    assert trace("partial", 4803) == trace("capped", 4803)
    assert trace("grid-30-8", 4601) == trace("grid-30-2", 4601)
    assert set(SEEDS["focus"]).isdisjoint(SEEDS["surface"])


def test_bootstrap_resamples_paired_unit_and_is_repeatable():
    assert interval([5]) is None
    assert interval([2, 2, 2]) == [2, 2]
    assert interval([-1, 0, 1]) == interval([-1, 0, 1])


def test_gain_excludes_early_arrivals_and_preserves_denominator():
    rows = [{"scheduled_s": t, "outcome": "queue_full", "first_s": None} for t in [1, 4, 6]]
    treatment = [dict(r, outcome="success", first_s=0.1) for r in rows]
    treatment[2]["outcome"] = "truncated"
    control = {"rows": rows, "samples": [{"ready": 1}]}
    moved = {"seed": 42, "rows": treatment, "samples": [{"t": 4, "target": 2, "ready": 1}]}
    result = step(control, moved, -2.5)
    assert result["eligible"] == 2 and result["extra"] == 1
    assert result["gain_per100"] == 50 and result["extra_pod_s"] == -2.5
    assert result["ready_lag_s"] is None


@pytest.mark.parametrize("history", [[], [0.04] * 4, [0.05] * 4 + [0]])
def test_invalid_calibration(history):
    with pytest.raises(ValueError):
        link_threshold(history)


def test_calibration_bound():
    assert link_threshold([0.03] * 5) == 0.16
    assert link_threshold([0.2] * 5) == pytest.approx(0.32)
    assert link_threshold([0.8] * 5) == pytest.approx(0.46)


def test_incomplete_matrix_is_never_summarized(tmp_path):
    source = ARCHIVE / "surface"
    for name in ["manifest.json", "checksums.json"]:
        (tmp_path / name).write_bytes((source / name).read_bytes())
    with pytest.raises(ValueError, match="Incomplete"):
        list(verify_inputs(tmp_path))


def test_cold_and_warm_require_matching_identity():
    pair = json.loads((ARCHIVE / "diagnostics/ready.json").read_text())["startup"]
    pair[0]["image_id"] = "other"
    with pytest.raises(ValueError, match="Unpaired"):
        startup(pair)


def test_real_deployment_and_relay_evidence():
    out = diagnose(ARCHIVE / "diagnostics")
    assert out["missing_scrapes"] == 3
    assert out["errors"] == {
        "throttle": {"429": 4, "success": 4},
        "unavailable": {"503": 8},
        "healthy": {"success": 8},
    }
    assert out["interruption"]["after_last_failure_s"] is not None
    assert out["network"][-1]["fixed"] == [1, 1]
    assert out["network"][-1]["calibrated"] == [4, 1]


def test_fresh_pair_can_be_summarized_without_the_archive(tmp_path):
    pair = tmp_path / "pair-0.json"
    pair.write_bytes((ARCHIVE / "diagnostics/ready.json").read_bytes())
    output = subprocess.check_output([sys.executable, "-m", "experiments.diagnostics", str(pair)])
    result = json.loads(output)
    archive = json.loads((ARCHIVE / "diagnostics/summary.json").read_text())
    assert result == {"startup": archive["cni_ready"], "interruption": archive["interruption"]}
