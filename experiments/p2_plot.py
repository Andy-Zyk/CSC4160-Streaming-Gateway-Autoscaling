"""Print-friendly comparison. Each panel has its own workload and denominator."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parents[1] / "results" / "p2"


def plot(folder=BASE):
    model, repeat, comparison = [
        json.loads((folder / path).read_text())
        for path in ("model/summary.json", "repeat/summary.json", "comparison.json")
    ]
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.7))
    fig.subplots_adjust(left=0.105, right=0.955, top=0.73, bottom=0.25, wspace=0.42)
    fig.text(0.042, 0.91, "How much does a second gateway change?", size=20, weight="bold")
    fig.text(
        0.043,
        0.847,
        "Separate experiments with a local language model and a synthetic provider on EC2.",
        size=11,
        color="#454545",
    )

    def compare(ax, dataset, names, legend, unit, title):
        ax.set_title(title, fontsize=13, loc="left", weight="bold", pad=14)
        ax.set_yticks(range(len(names)), labels=names)
        ax.set_ylim(len(names) - 0.5, -0.5)
        for j, (color, label) in enumerate(zip(("#252525", "#9e9e9e"), legend)):
            vals = [r[j] for r in dataset]
            positions = [i - 0.145 + j * 0.29 for i in range(len(vals))]
            ax.barh(positions, vals, height=0.23, label=label, color=color)
            for pos, val in zip(positions, vals):
                ax.annotate(
                    f"{val:.1f}",
                    (val, pos),
                    xytext=(5, 0),
                    textcoords="offset points",
                    va="center",
                    fontsize=10,
                    color="#222222",
                )
        ax.set_xlim(0, max(v for pair in dataset for v in pair) * 1.2)
        ax.set_xlabel(unit, labelpad=9)
        ax.legend(loc="upper left", bbox_to_anchor=(-0.025, -0.19), ncols=2, frameon=False)
        ax.grid(axis="x", color="#e7e7e7")
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, pad=6)

    labels = ["Short", "Mixed", "Long"]
    local = [
        [data[f"{kind}-{n}"]["timely_fraction"] * 100 for n in [1, 2]]
        for data in (model, repeat)
        for kind in ("short", "mixed", "long")
    ]
    compare(
        axes[0],
        local,
        labels + [s + " (repeat)" for s in labels],
        ["One gateway", "Two gateways"],
        "Timely streams (% of all requests)",
        "Local Qwen 0.5B   /   Fixed gateways",
    )
    lanes = comparison["A1_contrast"]["persistent"]["lanes"]
    cloud = [[s["p95_s"][place] for place in ["same", "cross"]] for s in lanes.values()]
    names = [
        key.split("-")[0].capitalize() + " / " + ("FIFO" if key.endswith("fifo") else "Pod")
        for key in lanes
    ]
    compare(
        axes[1],
        cloud,
        names,
        ["Same AZ", "Cross AZ"],
        "Mean first-content p95 (s)",
        "EC2   /   Continuing provider limit",
    )
    fig.text(
        0.043,
        0.025,
        "Left: 40 initial or 24 repeat requests per bar. Right: five matched schedules per bar, completed streams only.",
        size=10,
        color="#444444",
    )
    fig.savefig(folder / "overview.png", dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    plot()
