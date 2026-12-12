from src.lab import trace, SCENARIOS


def test_replay_is_seeded_and_request_mix_is_paired():
    a = trace('mixed', 7)
    assert a == trace('mixed', 7)
    assert a != trace('mixed', 8)
    assert len(a) == sum(length * rate for _, length, rate in SCENARIOS['mixed'])
    assert all(x[0] < y[0] for x, y in zip(a, a[1:]))
    assert sum(cancel for _, _, cancel in trace('cancel', 1)) > 0
