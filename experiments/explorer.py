"""Build a portable, offline trace viewer from the paired K3s validation set."""
import json
from pathlib import Path

from experiments.evaluate import evaluate, read


def build(folder, output):
    manifest = json.loads((folder / 'manifest.json').read_text())
    if manifest['backend'] != 'k3s-amd64':
        raise ValueError('Expected the Windows K3s validation set')
    seeds = manifest['seeds']
    lanes = ['confirmed', 'adaptive', 'guard']
    results = evaluate(folder, seeds, ['mixed', 'persistent'], lanes)
    data = {}
    for scenario, group in results.items():
        data[scenario] = {}
        for i, seed in enumerate(seeds):
            data[scenario][seed] = {}
            for lane in lanes:
                trial = read(folder / f'{scenario}-{seed}-{lane}.json.gz')
                stats = group['runs'][lane][i]
                samples = [{k: round(s[k], 4) if isinstance(s[k], float) else s[k]
                            for k in ('t', 'ready', 'queued', 'upstream', 'fresh_max',
                                      'target', 'reason', 'timely', 'desired', 'fresh_count')}
                           for s in trial['samples']]
                data[scenario][seed][lane] = dict(samples=samples, offered=stats['offered'],
                    timely=stats['timely'], p95=round(stats['first_p95_ms']),
                    rejected=stats['outcomes']['queue_full'],
                    seconds=round(stats['scheduled_seconds'], 1), end=round(trial['elapsed_s'], 2))
    template = Path(__file__).with_name('explorer.html').read_text(encoding='utf-8')
    payload = json.dumps(data, separators=(',', ':'), allow_nan=False).replace('<', r'\u003c')
    output.write_text(template.replace('__TRIALS__', payload), encoding='utf-8')


if __name__ == '__main__':
    build(Path('results/validation'), Path('results/explorer.html'))
