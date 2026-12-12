"""Show the recovery evidence and paired loopback outcomes side by side."""
import argparse
import json
from pathlib import Path
from statistics import mean

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from experiments.evaluate import evaluate, read

INK, MUTED, INDIGO, ORANGE = '#172342', '#505d74', '#51449e', '#ac512c'
LANES = ('guard', 'adaptive', 'confirmed')


def plot(root):
    fig, axes = plt.subplots(2, 2, figsize=(13, 7.6), height_ratios=[1.25, 1])
    fig.subplots_adjust(left=.077, right=.97, bottom=.12, top=.76, hspace=.36, wspace=.21)
    fig.text(.065, .924, 'Did the upstream recover?', size=23, weight='bold', color=INK)
    scenarios = [('mixed', 15, 'Upstream recovers as traffic rises'),
                 ('persistent', 8, 'Traffic rises under a continuing limit')]
    seeds = None
    for col, (scenario, change, title) in enumerate(scenarios):
        folder = root / scenario
        config = json.loads((folder / 'manifest.json').read_text())
        if config['backend'] != 'loopback-prestarted' or (seeds and seeds != config['seeds']):
            raise ValueError('Expected matched loopback experiments')
        seeds = config['seeds']
        runs = evaluate(folder, seeds, [scenario], LANES)[scenario]['runs']
        example = read(folder / f'{scenario}-{seeds[0]}-confirmed.json.gz')
        samples = example['samples']
        axis = axes[0, col]
        axis.set_title(title, loc='left', color=INK, weight='bold', size=14, pad=14)
        axis.axvline(0, color='#a8b7c5', lw=1)
        axis.axhline(160, color=MUTED, ls=':', lw=1.5)
        axis.text(-3.85, 169, '160 ms threshold', color=MUTED)
        for key, color, marker in [('upstream', ORANGE, 'o'), ('fresh_max', INDIGO, 's')]:
            axis.plot([s['t'] - change for s in samples],
                      [1000 * s[key] if s[key] else float('nan') for s in samples],
                      color=color, lw=2.4, marker=marker, ms=4.5, label=key)
        axis.set(xlim=(-4, 5), ylim=(0, 300), xlabel='Seconds from traffic change')
        if not col:
            axis.set_ylabel('First content (ms)')
        axis.spines[:].set_visible(False)
        axis.grid(axis='y', color='#e3ebf1')
        axis.tick_params(length=0, pad=5, colors=MUTED)
        table = axes[1, col]
        table.set_axis_off()
        table.set(xlim=(0, 1), ylim=(0, 1))
        xs = [.015, .385, .57, .78, .98]
        headers = ['Policy', 'Timely', 'p95', 'Rejected', 'Enabled s']
        for i, label in enumerate(headers):
            table.text(xs[i], .9, label, ha='right' if i else 'left', color=MUTED, weight='bold')
        table.axhspan(.06, .3, color='#eeecfb')
        for row, lane in enumerate(LANES):
            trials = runs[lane]
            values = [lane.capitalize(),
                      f"{100 * mean(r['slo_fraction'] for r in trials):.2f}%",
                      f"{mean(r['first_p95_ms'] for r in trials)/1000:.2f} s",
                      f"{100 * mean(r['outcomes']['queue_full']/r['offered'] for r in trials):.2f}%",
                      f"{mean(r['ready_seconds'] for r in trials):.1f}"]
            for i, value in enumerate(values):
                table.text(xs[i], .7 - .26 * row, value, size=11, va='center',
                           ha='right' if i else 'left', color=INDIGO if row == 2 else INK,
                           weight='bold' if row == 2 else 'normal')
    fig.text(.066, .865, f'Confirmed policy  /  seed {seeds[0]}', color=INK, size=11)
    fig.text(.355, .865, '●  Completed streams, 4 s median', color=ORANGE, size=11)
    fig.text(.67, .865, '■  Recent first chunks, maximum', color=INDIGO, size=11)
    fig.text(.066, .072, f'Means across {len(seeds)} paired seeds on Windows loopback. '
             'Timely requires first content within 500 ms and a complete stream. '
             'Latency uses successes only.', color=MUTED)
    fig.text(.066, .036, 'Enabled seconds count gateways eligible for routing. '
             'All processes were prestarted. Rejected requests exceeded the admission budget.', color=MUTED)
    fig.savefig(root / 'comparison.png', dpi=160)
    plt.close(fig)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dir', type=Path, default=Path('results/windows'))
    plot(parser.parse_args().dir)
