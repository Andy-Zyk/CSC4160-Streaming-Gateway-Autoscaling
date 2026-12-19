import asyncio
import json
import random
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from experiments.console import ORIGIN, Panel, application
from experiments.evaluate import read
from experiments.fairness import contrasts, describe, evaluate, inversions
from src.dispatch import Dispatcher
from src.lab import trace
from src.study import BLOCKS, SEEDS

ROOT = Path(__file__).resolve().parents[1] / "results" / "paired"


@pytest.mark.parametrize("batch,expected", [("L1", 80), ("L2", 40), ("A1", 40), ("A2", 20)])
def test_factorial_design(batch, expected):
    identities = [
        (s, case.lane, seed)
        for s, cases in BLOCKS[batch]
        for case in cases
        for seed in SEEDS[batch]
    ]
    assert len(set(identities)) == len(identities) == expected


def test_after_arrival_inversions_ignore_ties():
    rows = [{"arrival_order": i, "t": t} for i, t in enumerate([3, 1, 1, 2])]
    assert inversions(rows[::-1], lambda r: r["t"]) == 3


def test_inversions_match_direct_count_for_shuffled_and_tied_samples():
    rng = random.Random(4160)
    for size in (0, 1, 2, 10, 100, 512):
        times = [rng.randrange(17) for _ in range(size)]
        rows = [{"arrival_order": i, "t": t} for i, t in enumerate(times)]
        rng.shuffle(rows)
        expected = sum(later < t for i, t in enumerate(times) for later in times[i + 1 :])
        assert inversions(rows, lambda r: r["t"]) == expected


def test_matched_contrasts_reject_wrong_order():
    with pytest.raises(ValueError, match="Unpaired"):
        contrasts({"adaptive-fixed-local": [{"seed": 1}], "adaptive-fixed-fifo": [{"seed": 2}]})


@pytest.mark.parametrize("seed", SEEDS["L2"])
def test_l2_has_identical_arrivals(seed):
    assert trace("mixed", seed) == trace("unrecovered", seed)


@pytest.mark.parametrize(
    "fault", ["budget", "sequence", "missing_end", "ledger", "fifo", "timestamps"]
)
def test_invalid_trial_rejected(fault):
    trial = read(ROOT / "L1" / "persistent-4501-adaptive-fixed-fifo.json.gz")
    r = trial["rows"][0]
    s = trial["samples"][0]
    if fault == "budget":
        r["admission_limit"] = 80
    elif fault == "sequence":
        r["arrival_order"] = 0
    elif fault == "missing_end":
        r["end_event"] = False
    elif fault == "ledger":
        s["outstanding"] += 1
    elif fault == "fifo":
        r["dispatch_order"], trial["rows"][1]["dispatch_order"] = 1, 0
    elif fault == "timestamps":
        s["t"] = trial["elapsed_s"]
    with pytest.raises(ValueError):
        describe(trial)


@pytest.mark.parametrize("batch", ["L1", "L2", "A1", "A2"])
def test_checked_in_study_regenerates(batch):
    root = ROOT / batch
    computed = evaluate(root)
    assert computed == json.loads((root / "summary.json").read_text())
    for group in computed["results"].values():
        for lane, rows in group["runs"].items():
            assert all(sum(r["outcomes"].values()) == r["offered"] for r in rows)
            if lane.endswith("fifo"):
                assert all(not r["dispatch_inversions"] for r in rows)


def test_interrupted_not_evaluable(tmp_path):
    (tmp_path / "interrupted").touch()
    with pytest.raises(ValueError, match="Interrupted"):
        evaluate(tmp_path, partial=True)


async def test_control_rejects_remote_origin_and_unknown_action():
    panel = Panel()
    request = SimpleNamespace(
        headers={"Origin": "https://example.org", "X-Study": "local"},
        match_info={"action": "recovery"},
    )
    with pytest.raises(web.HTTPForbidden):
        await panel.control(request)
    request.headers["Origin"] = ORIGIN
    request.match_info["action"] = "L1"
    with pytest.raises(web.HTTPBadRequest):
        await panel.control(request)
    request.match_info["action"] = "stop"
    with pytest.raises(web.HTTPConflict):
        await panel.control(request)


async def test_rejects_rebinding_host():
    async with (
        TestClient(TestServer(application())) as client,
        client.get("/", headers={"Host": "other.invalid"}) as response,
    ):
        assert response.status == 403


async def test_stop_waiting_ticket_when_no_capacity():
    d = Dispatcher("fixed", "fifo")
    d.update({"a": "url"})
    from contextlib import AsyncExitStack

    async with AsyncExitStack() as stack:
        for _ in range(4):
            await stack.enter_async_context(d.route(d.arrive()))
        async with asyncio.timeout(1):
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.01):
                    async with d.route(d.arrive()):
                        pytest.fail("Should not start")
        assert d.outstanding == 4 and not d.waiting
    assert not d.outstanding
