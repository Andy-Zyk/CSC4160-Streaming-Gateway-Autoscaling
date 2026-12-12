"""Draw trial-level ranges and paired effects from the two summaries."""
import argparse
import json
from pathlib import Path
from statistics import mean

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

COLORS = {'cpu': '#687585', 'concurrency': '#2855a5', 'guard': '#007867',
          'adaptive': '#bc4a21'}
LABELS = {'cpu': 'CPU HPA', 'concurrency': 'Concurrency',
          'guard': 'Guarded', 'adaptive': 'Adaptive'}
TITLES = {'burst': 'Burst', 'limited': 'Limited', 'mixed': 'Recovery',
          'decode': 'Slow output', 'cancel': 'Cancellation', 'persistent': 'Still limited'}


def panel(axis, data, scenarios, lanes, key, title, multiplier=1):
    x = np.arange(len(scenarios))
    for lane, offset in zip(lanes, np.linspace(-.22, .22, len(lanes))):
        runs = [[r[key] * multiplier for r in data[s]['runs'][lane]] for s in scenarios]
        centers = np.array(list(map(mean, runs)))
        errors = [centers - np.min(runs, axis=1), np.max(runs, axis=1) - centers]
        axis.bar(x + offset, centers, width=.19, color=COLORS[lane], label=LABELS[lane])
        axis.errorbar(x + offset, centers, np.maximum(0, errors), fmt='none', capsize=2.6,
                      color='#263848', linewidth=1.1)
    axis.set_xticks(x, [TITLES[s] for s in scenarios])
    axis.set_title(title, loc='left', pad=13, fontweight='bold', fontsize=13)


def plot(folder):
    formal = json.loads((folder / 'formal.json').read_text())
    follow = json.loads((folder / 'replication.json').read_text())
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10,
                         'text.color': '#182f41', 'xtick.color': '#334961',
                         'ytick.color': '#334961'})
    fig, axes = plt.subplots(2, 2, figsize=(14, 8.4))
    fig.subplots_adjust(left=.065, right=.98, top=.825, bottom=.13, hspace=.45, wspace=.19)
    fig.text(.063, .937, 'When does another gateway help?', weight='bold', size=22)
    fig.text(.065, .892, 'Kubernetes  •  Synthetic SSE streams  •  500 ms first-content target with complete delivery', size=11)
    lanes = ['cpu', 'concurrency', 'guard']
    scenarios = ['burst', 'limited', 'mixed', 'decode']
    panel(axes[0, 0], formal, scenarios, lanes, 'slo_fraction', 'Timely replies (% of arrivals)', 100)
    panel(axes[0, 1], formal, scenarios, lanes, 'scheduled_seconds', 'Scheduled replica-seconds per trial')
    panel(axes[1, 1], follow, ['limited', 'mixed', 'decode', 'persistent'],
          ['concurrency', 'guard', 'adaptive'], 'slo_fraction', 'Follow-up · timely replies (%)', 100)
    axis = axes[1, 0]
    axis.set_title('Extra timely replies after adding one replica', loc='left',
                   pad=13, fontweight='bold', fontsize=13)
    for x, scenario in enumerate(scenarios):
        values = [e['extra_timely'] for e in formal[scenario]['replay']]
        axis.scatter(x + np.linspace(-.12, .12, len(values)), values,
                     color='#70738d', s=26, zorder=3)
        axis.hlines(mean(values), x - .23, x + .23, color='#182f41', linewidth=2)
        axis.text(x, max(values) + 22, f'{mean(values):+.1f}', ha='center', weight='bold')
    axis.set_xlim(-.55, len(scenarios) - .45)
    axis.set_xticks(range(len(scenarios)), [TITLES[s] for s in scenarios])
    axis.set_ylim(-20, axis.get_ylim()[1] + 60)
    for axis in axes.flat:
        axis.grid(axis='y', color='#dce4ea', linewidth=.8)
        axis.set_axisbelow(True)
        axis.spines[:].set_visible(False)
        axis.tick_params(length=0, pad=7)
    for axis in (axes[0, 0], axes[1, 1]):
        axis.set_ylim(0, 100)
    handles = [plt.Rectangle((0, 0), 1, 1, color=color) for color in COLORS.values()]
    fig.legend(handles, list(LABELS.values()), ncol=4, loc='upper right',
               bbox_to_anchor=(.985, .977), frameon=False, columnspacing=1.2)
    fig.text(.066, .038, 'Bars show five-run means and min–max ranges. Dots compare paired arrivals after the step. '
             'Follow-up uses five new seeds.', color='#46576c')
    fig.savefig(folder / 'overview.png', dpi=170)
    plt.close(fig)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--dir', type=Path, default=Path('results'))
    plot(parser.parse_args().dir)
