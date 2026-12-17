from src.policy import Policy


def test_guard_scaling_recovery_and_pressure_override():
    policy = Policy()
    state = dict(ready=1, outstanding=11, upstream=.35, gap=.04, pressure=False)
    assert policy.decide(0, **state)[0] == 1
    assert policy.decide(2, **state)[0] == 1
    assert policy.decide(12, **state) == (2, 'probe')
    assert policy.decide(14, **{**state, 'ready': 2})[0] == 2
    assert policy.decide(16, **{**state, 'upstream': .04})[0] == 4
    assert policy.decide(18, **{**state, 'pressure': True})[0] == 4


def test_slow_decode_alone_does_not_block_useful_scaling():
    policy = Policy()
    assert policy.decide(0, 1, 10, .04, .24, False) == (2, 'probe')
    assert policy.decide(2, 2, 10, .04, .24, False)[0] == 3


def test_concurrency_baseline_and_downscale_stabilization():
    policy = Policy(guard=False)
    assert policy.decide(0, 1, 11, .36, .04, False)[0] == 4
    assert policy.decide(2, 4, 1, .04, .04, False)[0] == 4
    assert policy.decide(10, 4, 1, .04, .04, False)[0] == 1


def test_adaptive_rapid_backlog_releases_hold_and_decode_uses_full_target():
    from src.policy import AdaptivePolicy
    policy = AdaptivePolicy()
    assert policy.decide(0, 1, 10, .24, .04, False)[0] == 1
    assert policy.decide(2, 1, 17, .24, .04, False)[0] == 1
    assert policy.decide(2.5, 1, 25, .24, .04, False) == (4, 'surge')
    assert policy.decide(4, 1, 10, .04, .18, False) == (4, 'decode')
    assert policy.decide(5, 1, 20, .24, .04, False, throttled=True)[0] == 1


def test_confirmed_ignores_surges_until_first_content_recovers():
    from src.policy import ConfirmedPolicy
    policy = ConfirmedPolicy()
    assert policy.decide(0, 1, 8, .24, .04, False) == (1, 'hold')
    assert policy.decide(.5, 1, 20, .24, .04, False,
                         fresh_count=3, fresh_max=.24) == (1, 'hold')
    assert policy.decide(1, 1, 24, .24, .04, False,
                         fresh_count=2, fresh_max=.04) == (1, 'hold')
    fresh = dict(fresh_count=3, fresh_max=.06)
    assert policy.decide(1.5, 1, 30, .24, .04, False, throttled=True, **fresh) == (1, 'hold')
    assert policy.decide(2, 1, 40, .24, .04, False, **fresh) == (4, 'recovered')


def test_confirmed_preserves_probe_pressure_decode_and_stabilization():
    from src.policy import ConfirmedPolicy
    policy = ConfirmedPolicy()
    assert policy.decide(0, 1, 12, .24, .04, False) == (1, 'hold')
    assert policy.decide(24, 1, 12, .24, .04, False) == (2, 'probe')
    assert policy.decide(26, 2, 12, .24, .04, True) == (4, 'pressure')
    assert policy.decide(28, 4, 2, .04, .04, False) == (4, 'stabilize')
    assert policy.decide(36, 4, 2, .04, .04, False) == (1, 'drain')
    assert policy.decide(38, 1, 12, .04, .18, False) == (4, 'decode')
