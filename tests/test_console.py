from types import SimpleNamespace

import pytest
from aiohttp import web

from experiments.console import ORIGIN, Panel, outcome, replay
from experiments.release import estimate


@pytest.mark.parametrize("preset", ["limited", "recovery"])
def test_recording_is_ordered_and_only_includes_observed_assignments(preset):
    run = replay(preset)
    assert run["seed"] == 4702 and run["status"] == "Complete"
    times = [e["t"] for e in run["events"]]
    assert times == sorted(times)
    assert len(run["records"]) == 4
    for sample in run["events"]:
        if not sample.get("final"):
            assert all(0 <= t <= sample["t"] for t in sample["first_use_s"].values())


def test_duplicate_final_is_not_four_lanes():
    data = replay("limited")
    finals = [event for event in data["events"] if event.get("final")]
    data["events"] = finals
    finals[0]["stopped"] = True
    assert outcome(data) == "Stopped"
    finals[0] = finals[1]
    assert outcome(data) == "Incomplete"


def test_drain_requires_retiring_pod_and_final_count():
    data = replay("drain")
    assert data["status"] == "Complete"
    data["events"][-1]["exiting_pod_success"] = 19
    assert outcome(data) == "Incomplete"
    data["events"].pop()
    assert outcome(data) == "Incomplete"


@pytest.mark.parametrize("name", ["burst", "../private", "unknown"])
def test_no_recording_fallback(name):
    with pytest.raises(web.HTTPNotFound):
        replay(name)


async def test_preset_origin_and_active_job_guards():
    panel = Panel()
    request = SimpleNamespace(headers={}, match_info={"action": "drain"})
    with pytest.raises(web.HTTPForbidden):
        await panel.control(request)
    request.headers = {"Origin": ORIGIN, "X-Study": "local"}
    panel.job = SimpleNamespace(done=lambda: False)
    panel.state = {"preset": "drain"}
    for action in ("burst", "stop"):
        request.match_info["action"] = action
        with pytest.raises(web.HTTPConflict):
            await panel.control(request)


def test_concurrent_cost_window_and_zero_goodput():
    window = estimate([[5, 7], [10, 3]], 0)
    assert window["measured_workload_s"] == 17
    assert window["modeled_usd_per_1000_timely"] is None
    hour = estimate([[3600, 3500]], 1000)
    assert hour["modeled_window_usd"] == hour["modeled_usd_per_1000_timely"] == 0.098044
