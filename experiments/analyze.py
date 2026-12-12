"""Recompute trial-level statistics directly from retained request records."""
import json
from pathlib import Path

import numpy as np


def percentile(values, q):
    return float(np.percentile(values, q)) if values else None


def weighted_cpu(samples, key):
    # cpu_percent describes the interval since its previous call, not a point.
    previous = 0.0
    weighted = 0.0
    for sample in samples:
        duration = sample['t'] - previous
        weighted += sample[key] * duration
        previous = sample['t']
    return weighted / previous if previous > 0 else 0.0


def summarize(rows, elapsed, slo=.5):
    successful = [r for r in rows if r['outcome'] == 'success']
    timely = [r for r in successful if r['first_s'] <= slo]
    n = len(rows)
    return {
        'offered': n, 'success': len(successful),
        'error_fraction': (n - len(successful)) / n if n else None,
        'slo_fraction': len(timely) / n if n else None,
        'throughput': len(successful) / elapsed,
        'slo_goodput': len(timely) / elapsed,
        'first_p50_ms': percentile([r['first_s'] * 1000 for r in successful], 50),
        'first_p95_ms': percentile([r['first_s'] * 1000 for r in successful], 95),
        'completion_p95_ms': percentile([r['duration_s'] * 1000 for r in successful], 95),
        'lag_p95_ms': percentile([r['lag_s'] * 1000 for r in rows], 95),
        'elapsed_s': elapsed,
    }


def load_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line]


def analyze(root=Path('results/evaluation')):
    trials = []
    for path in sorted(root.glob('*/trial.json')):
        meta = json.loads(path.read_text())
        rows = load_jsonl(path.parent / 'client.jsonl')
        gateways = [r for p in path.parent.glob('gateway-*.jsonl') for r in load_jsonl(p)]
        upstream = load_jsonl(path.parent / 'upstream.jsonl')
        resources = load_jsonl(path.parent / 'samples.jsonl')
        # Warm-up IDs are deliberately excluded from stage summaries.
        gateways = [r for r in gateways if not r['rid'].startswith('warm')]
        upstream = [r for r in upstream if not r['rid'].startswith('warm')]
        assert len(rows) == meta['offered'] == len(gateways)
        assert len({r['rid'] for r in rows}) == len(rows)
        stats = summarize(rows, meta['elapsed_s'])
        for label, values in [('queue', [r['queue_s'] for r in gateways if r['queue_s'] is not None]),
                              ('upstream_first', [r['upstream_first_s'] for r in gateways
                                                  if r['upstream_first_s'] is not None]),
                              ('upstream_queue', [r['queue_s'] for r in upstream if 'queue_s' in r])]:
            stats[label + '_p95_ms'] = percentile([v * 1000 for v in values], 95)
        stats.update({
            'gateway_cpu_mean_pct': weighted_cpu(resources, 'gateway_cpu_pct'),
            'gateway_rss_peak_mib': max(s['gateway_rss_mib'] for s in resources),
            'generator_cpu_mean_pct': weighted_cpu(resources, 'generator_cpu_pct'),
            'process_seconds': meta['replicas'] * meta['elapsed_s'],
            'resource_sample_coverage_s': resources[-1]['t'],
        })
        trials.append({**meta, **stats})
    Path('results/summary.json').write_text(json.dumps(trials, indent=2))
    return trials


if __name__ == '__main__':
    for trial in analyze():
        print(trial['scenario'], trial['replicas'], trial['seed'],
              round(trial['first_p95_ms'], 1), trial['success'], '/', trial['offered'])
