import time
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from src.control import watch
from src.dispatch import Dispatcher
from src.probe import AgeAwarePolicy, Observation

BASE = Observation(0.4, 1, 30, {"original": 0.01})
USED = Observation(0.5, 1, 46, {"original": 0.01, "new": 5.4})


def decide(p, t, obs=BASE, **kwargs):
    args = {
        "now": t,
        "ready": len(obs.first_use),
        "outstanding": 20,
        "upstream": 0.18,
        "gap": 0.04,
        "pressure": False,
        "observation": obs,
        "fresh_count": 3,
        "fresh_max": 0.18,
    }
    return p.decide(**(args | kwargs))


def probe():
    p = AgeAwarePolicy()
    assert decide(p, 2) == (1, "hold")
    assert decide(p, 2.5) == (2, "age-probe")
    return p


def test_requires_service_and_complete_measurement_window():
    p = probe()
    assert decide(p, 5, replace(USED, first_use={"original": 0.01, "new": None})) == (
        2,
        "measuring",
    )
    assert decide(p, 5.5, USED) == (2, "measuring")
    gain = replace(USED, goodput=3, arrivals=67)
    assert decide(p, 7.4, gain) == (2, "measuring")
    assert decide(p, 7.5, gain) == (4, "probe-gain")
    assert p.last_result == "gain"


def test_flat_window_cools_down_and_resets():
    p = probe()
    decide(p, 5.5, USED)
    assert decide(p, 8, replace(USED, arrivals=70)) == (2, "probe-flat")
    assert decide(p, 13.99, USED) == (2, "cooldown")
    assert decide(p, 14, USED) == (2, "hold")
    assert decide(p, 14.5, USED) == (3, "age-probe")


def test_throttle_blocks_probes_but_not_local_pressure():
    p = AgeAwarePolicy()
    assert decide(p, 1, throttled=True)[0] == 1
    assert decide(p, 26, throttled=True)[0] == 1
    assert decide(p, 27, throttled=True, pressure=True) == (4, "pressure")


@pytest.mark.parametrize("kw", [{"fresh_count": 1}, {"fresh_max": 0.23}])
def test_insufficient_or_changed_response_is_unknown(kw):
    p = probe()
    decide(p, 5.5, USED)
    assert decide(p, 8, replace(USED, arrivals=60), **kw) == (2, "probe-unknown")


def test_recovery_and_missing_samples_cancel_measurement():
    p = probe()
    assert decide(p, 5, replace(USED, complete=False)) == (2, "missing")
    assert p.last_result == "unknown"
    assert decide(p, 5.5, USED, fresh_max=0.04) == (4, "recovered")


def test_stale_demand_does_not_count_as_gain():
    p = probe()
    decide(p, 5.5, USED)
    assert decide(p, 8, replace(USED, goodput=3)) == (2, "probe-unknown")


def test_probe_without_traffic_expires():
    p = probe()
    assert decide(p, 12, replace(USED, first_use={"original": 0.01, "new": None})) == (
        2,
        "probe-unknown",
    )


def test_slow_rollout_can_start_a_measurement_on_first_assignment():
    p = probe()
    late = replace(USED, first_use={"original": 0.01, "new": 12.1})
    assert decide(p, 12.5, late) == (2, "measuring")
    assert decide(p, 14.5, replace(late, arrivals=65, goodput=1.5)) == (4, "probe-gain")


@pytest.mark.parametrize(
    "pods", [{}, {"old": "http://old"}, {"old": "http://old", "new": "http://new"}]
)
async def test_incomplete_scrape_reaches_policy_even_during_rollout(monkeypatch, pods):
    complete = []
    original = AgeAwarePolicy.decide

    def observe(self, *args, observation, **kwargs):
        complete.append(observation.complete)
        return original(self, *args, observation=observation, **kwargs)

    monkeypatch.setattr(AgeAwarePolicy, "decide", observe)
    cluster = AsyncMock()
    cluster.scale.return_value = 2
    cluster.pods.return_value = pods, 2
    observed = {"cpu_seconds": 0, "outstanding": 1, "active": 1, "peak_rss_kib": 100,
                "upstream": .18, "queue": 0, "gap": .04, "throttled": 0}
    cluster.metrics.side_effect = [observed, None] if len(pods) == 2 else [None]
    stream = watch(cluster, "age", time.monotonic(), dispatch=Dispatcher("fixed", "fifo"))
    try:
        _, sample = await anext(stream)
        assert complete == [False]
        assert (sample["target"], sample["reason"]) == (2, "missing")
        cluster.scale.assert_awaited_once_with("age")
    finally:
        await stream.aclose()


def test_ablation_switches_are_independent():
    noage = AgeAwarePolicy(age=False)
    nofeedback = AgeAwarePolicy(feedback=False)
    for t in (2, 2.5, 3, 3.5):
        assert decide(noage, t) == (1, "hold")
    assert decide(noage, 26) == (2, "probe")
    decide(nofeedback, 2)
    assert decide(nofeedback, 2.5) == (2, "age-probe")
    assert decide(nofeedback, 6, USED) == (2, "hold")
    assert decide(nofeedback, 6.5, USED) == (3, "age-probe")


def test_never_exceeds_four_replicas_and_preserves_scale_in():
    p = AgeAwarePolicy()
    assert decide(p, 2, ready=4) == (4, "steady")
    assert decide(p, 3, ready=4) == (4, "steady")
    assert decide(p, 5, ready=4, outstanding=1) == (4, "stabilize")
    assert decide(p, 12, ready=4, outstanding=1) == (1, "drain")


def test_min_gain_filters_small_goodput_jitter():
    with pytest.raises(ValueError, match="non-negative"):
        AgeAwarePolicy(min_gain=-0.1)
    p = AgeAwarePolicy(min_gain=0.5)
    assert decide(p, 2) == (1, "hold")
    assert decide(p, 2.5) == (2, "age-probe")
    decide(p, 5.5, USED)
    assert decide(p, 7.6, replace(USED, goodput=1.4, arrivals=60)) == (2, "probe-flat")
    p2 = AgeAwarePolicy(min_gain=0.5)
    assert decide(p2, 2) == (1, "hold")
    assert decide(p2, 2.5) == (2, "age-probe")
    decide(p2, 5.5, USED)
    assert decide(p2, 7.6, replace(USED, goodput=1.6, arrivals=60)) == (4, "probe-gain")
