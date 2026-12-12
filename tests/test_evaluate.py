import pytest

from experiments.evaluate import integrate, replay_effect


def test_replica_seconds_cover_startup_and_final_drain():
    samples = [{'t': .1, 'ready': 1}, {'t': 2, 'ready': 2}, {'t': 5, 'ready': 1}]
    assert integrate(samples, 6, 'ready') == pytest.approx(9)


def test_replay_counts_only_matched_requests_after_the_step():
    def request(t, first, outcome='success'):
        return dict(scheduled_s=t, first_s=first, outcome=outcome)

    control = [request(1, .7), request(5, .9), request(6, .8)]
    step = [request(1, .1), request(5, .5), request(6, .1, 'truncated')]
    assert replay_effect(control, step, 4.2) == 1
    with pytest.raises(ValueError):
        replay_effect(control, step[:-1], 4.2)
