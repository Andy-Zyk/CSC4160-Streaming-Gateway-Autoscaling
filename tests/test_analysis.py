import pytest

from experiments.analyze import summarize


def test_failures_and_slow_successes_stay_in_offered_denominator():
    rows = [
        {'outcome': 'success', 'first_s': .1, 'duration_s': .2, 'lag_s': .001},
        {'outcome': 'success', 'first_s': .9, 'duration_s': 1.1, 'lag_s': .002},
        {'outcome': 'http_503', 'first_s': None, 'duration_s': .01, 'lag_s': .003},
    ]
    result = summarize(rows, elapsed=2, slo=.5)
    assert result['offered'] == 3
    assert result['success'] == 2
    assert result['error_fraction'] == pytest.approx(1 / 3)
    assert result['slo_fraction'] == pytest.approx(1 / 3)
    assert result['throughput'] == 1
    assert result['slo_goodput'] == .5
    assert result['first_p95_ms'] == pytest.approx(860)


def test_all_failed_trial_has_no_latency_percentile():
    result = summarize([{'outcome': 'timeout', 'first_s': None,
                         'duration_s': 20, 'lag_s': .01}], elapsed=20, slo=.5)
    assert result['first_p95_ms'] is None
    assert result['error_fraction'] == 1
    assert result['slo_fraction'] == 0


def test_cpu_samples_are_weighted_by_actual_interval():
    from experiments.analyze import weighted_cpu
    samples = [{'t': .01, 'cpu': 100}, {'t': 1.0, 'cpu': 0}]
    assert weighted_cpu(samples, 'cpu') == pytest.approx(1.0)
