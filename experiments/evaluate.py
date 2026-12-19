"""Validate trace pairing and recompute results from compressed client and Pod records."""
import argparse
import gzip
import itertools
import json
import math
from collections import Counter
from pathlib import Path
from statistics import mean

from experiments.analyze import percentile, summarize
from src.lab import FOLLOWUP, LANES, SCENARIOS, WORKLOADS, trace


def integrate(samples, elapsed, field):
    # Hold the first sample back to t=0, then use the last observation until drain.
    starts = [0] + [s['t'] for s in samples[1:]]
    ends = starts[1:] + [elapsed]
    return sum((end - start) * s[field] for start, end, s in zip(starts, ends, samples))


def timely(row):
    return row['outcome'] == 'success' and row['first_s'] <= .5


def replay_effect(control, step, decision):
    if [r['scheduled_s'] for r in control] != [r['scheduled_s'] for r in step]:
        raise ValueError('Unpaired replay')
    return sum(int(timely(b)) - int(timely(a)) for a, b in zip(control, step)
               if a['scheduled_s'] >= decision)


def metrics(trial):
    rows, samples = trial['rows'], trial['samples']
    elapsed = trial['elapsed_s']
    schedule = [(r['scheduled_s'], r['phase'], r['cancel_requested']) for r in rows]
    if schedule != trace(trial['scenario'], trial['seed']):
        raise ValueError('Arrival trace differs from its registered seed')
    if [r['rid'] for r in rows] != list(range(len(rows))):
        raise ValueError('Missing or duplicated request ID')
    if not samples or not all(0 < s['ready'] <= 4 for s in samples):
        raise ValueError('Invalid Ready replica trace')
    if not (math.isfinite(elapsed) and elapsed > 0 and 0 <= samples[0]['t']
            and samples[-1]['t'] <= elapsed
            and all(a['t'] < b['t'] for a, b in itertools.pairwise(samples))):
        raise ValueError('Invalid sample times')
    for row in rows:
        if row['outcome'] == 'success' and not (
            row['first_s'] is not None and 0 <= row['first_s'] <= row['duration_s']
            and math.isfinite(row['duration_s'])
        ):
            raise ValueError('Invalid completed stream timing')
    stats = summarize(rows, elapsed)
    outcomes = Counter(r['outcome'] for r in rows)
    stats['error_fraction'] = 1 - (stats['success'] + outcomes['cancelled']) / len(rows)
    stats['outcomes'] = outcomes
    stats['timely'] = sum(map(timely, rows))
    stats['gap_p95_ms'] = percentile([r['gap_s'] * 1000 for r in rows
                                      if r['outcome'] == 'success'], 95)
    for key in ('ready', 'scheduled', 'desired', 'cpu'):
        stats[key + '_seconds'] = integrate(samples, elapsed, key)
    stats['max_ready'] = max(s['ready'] for s in samples)
    stats['peak_pod_rss_mib'] = max(s['peak_rss_kib'] for s in samples) / 1024
    stats['incomplete_scrapes'] = sum(s['observed'] != s['ready'] for s in samples)
    stats['actions'] = Counter(s['reason'] for s in samples if s['reason'] != 'observe')
    stats['pods_serving'] = len({r['pod'] for r in rows if r['pod']})
    stats['phase_slo'] = [mean(timely(r) for r in rows if r['phase'] == i)
                          for i in range(len(WORKLOADS[trial['scenario']]))]
    return stats


def read(path):
    with gzip.open(path, 'rt') as f:
        return json.load(f)


def evaluate(root, seeds, scenarios=SCENARIOS, lanes=LANES):
    for keys in (seeds, scenarios, lanes):
        if not keys or len(keys) != len(set(keys)):
            raise ValueError('Expected non-empty, unique trial identifiers')
    results = {}
    for scenario in scenarios:
        runs = {lane: [] for lane in lanes}
        effects = []
        for seed in seeds:
            pair = {}
            for lane in lanes:
                trial = read(root / f'{scenario}-{seed}-{lane}.json.gz')
                if (trial['lane'], trial['scenario'], trial['seed']) != (lane, scenario, seed):
                    raise ValueError('Wrong trial metadata')
                runs[lane].append(dict(seed=seed, **metrics(trial)))
                if lane in ('one', 'plus'):
                    pair[lane] = trial
            if len(pair) != 2:
                continue
            samples = pair['plus']['samples']
            decision = next(s['t'] for s in samples if s['target'] == 2)
            ready = next((s['t'] for s in samples if s['ready'] == 2), None)
            extra = replay_effect(pair['one']['rows'], pair['plus']['rows'], decision)
            effects.append(dict(seed=seed, decision_s=decision, ready_s=ready, extra_timely=extra,
                                extra_scheduled_s=runs['plus'][-1]['scheduled_seconds']
                                - runs['one'][-1]['scheduled_seconds']))
        results[scenario] = dict(runs=runs, replay=effects)
    return results


def report(results, local=False):
    allocation = 'enabled s' if local else 'scheduled s'
    for scenario, group in results.items():
        print(f'\n{scenario:12}   SLO %  errors %   good/s   p95 ms   {allocation}')
        for lane, runs in group['runs'].items():
            p95s = [r['first_p95_ms'] for r in runs]
            latency = f'{mean(p95s):8.1f}' if None not in p95s else '     n/a'
            print(f"{lane:12} {mean(r['slo_fraction'] for r in runs)*100:7.2f}"
                  f" {mean(r['error_fraction'] for r in runs)*100:9.2f}"
                  f" {mean(r['slo_goodput'] for r in runs):8.2f}"
                  f" {latency}"
                  f" {mean(r['scheduled_seconds'] for r in runs):13.1f}")
        if group['replay']:
            print('Additional timely replies after +1:', [e['extra_timely'] for e in group['replay']])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    followup = LANES == FOLLOWUP
    directory = 'replication' if followup else 'formal'
    parser.add_argument('--input', type=Path, default=Path('results') / directory)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--seeds', type=int, nargs='+')
    parser.add_argument('--scenarios', choices=WORKLOADS, nargs='+')
    parser.add_argument('--lanes', choices=sorted(set(LANES + FOLLOWUP + ('confirmed',))), nargs='+')
    args = parser.parse_args()
    manifest = args.input / 'manifest.json'
    config = json.loads(manifest.read_text()) if manifest.exists() else {}
    local = config.get('backend') == 'loopback-prestarted'
    defaults = range(4211, 4216) if followup else range(4161, 4166)
    result = evaluate(args.input, args.seeds or config.get('seeds', defaults),
                      args.scenarios or config.get('scenarios', SCENARIOS),
                      args.lanes or config.get('lanes', LANES))
    output = args.output
    if output is None:
        # Never replace a published summary with a partial or local experiment.
        if local or args.input != Path('results') / directory or any(
                (args.seeds, args.scenarios, args.lanes)):
            output = args.input / 'summary.json'
        else:
            output = Path('results') / (directory + '.json')
    output.write_text(json.dumps(result, indent=2, allow_nan=False) + '\n')
    report(result, local)
