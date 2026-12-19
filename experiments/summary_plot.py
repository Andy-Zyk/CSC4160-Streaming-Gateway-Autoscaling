"""Render a grayscale summary of queue fairness and upstream wait shift."""

import json
from pathlib import Path
from statistics import mean

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

RESULTS = Path(__file__).resolve().parents[1] / "results"


def _load(relative):
    return json.loads((RESULTS / relative).read_text(encoding="utf-8"))


def plot(output=None):
    output = output or (RESULTS / "p2" / "wait_shift.png")
    l1 = _load("paired/L1/summary.json")["results"]["persistent"]["runs"]
    a1 = _load("paired/A1/summary.json")["results"]["persistent"]["runs"]
    cross = _load("p2/cross/A1/summary.json")["results"]["persistent"]["runs"]
    repeat = _load("p2/repeat/summary.json")

    fig, (ax_q, ax_m) = plt.subplots(1, 2, figsize=(13, 5.2))
    fig.subplots_adjust(left=0.07, right=0.97, top=0.71, bottom=0.25, wspace=0.27)
    fig.text(
        0.045,
        0.91,
        "Queue fairness eliminates >10 s waits; adding gateways moves wait upstream",
        size=16.5,
        weight="bold",
        color="#1a1a1a",
    )
    fig.text(
        0.045,
        0.848,
        "Left: continuing provider limit (fixed cap 68, seeds 4501–4505). Right: local Qwen2.5-0.5B long outputs (seeds 5301–5303).",
        size=10.5,
        color="#4a4a4a",
    )

    # Panel A: Tail waits > 10 s (Pod queue vs Shared FIFO)
    hosts = [("Local", l1), ("EC2 1-AZ", a1), ("EC2 2-AZ", cross)]
    x = np.arange(len(hosts))
    width = 0.34
    pod_over = [sum(r["over10"] for r in data["adaptive-fixed-local"]) for _, data in hosts]
    fifo_over = [sum(r["over10"] for r in data["adaptive-fixed-fifo"]) for _, data in hosts]
    pod_timely = [mean(r["timely_pct"] for r in data["adaptive-fixed-local"]) for _, data in hosts]
    fifo_timely = [mean(r["timely_pct"] for r in data["adaptive-fixed-fifo"]) for _, data in hosts]

    b1 = ax_q.bar(x - width / 2, pod_over, width, color="#262626", label="Pod queue")
    b2 = ax_q.bar(
        x + width / 2, fifo_over, width, color="#b8b8b8", edgecolor="#3a3a3a", linewidth=0.8, label="Shared FIFO"
    )
    for bar, val in zip(b1, pod_over):
        ax_q.text(bar.get_x() + bar.get_width() / 2, val + 3, str(val), ha="center", va="bottom", fontsize=10, color="#1a1a1a")
    for bar, val in zip(b2, fifo_over):
        ax_q.text(bar.get_x() + bar.get_width() / 2, val + 3, str(val), ha="center", va="bottom", fontsize=10, color="#1a1a1a")
    ax_q.set_ylim(0, 148)
    ax_q.set_xticks(
        x,
        [f"{label}\n(timely {pt:.1f}% → {ft:.1f}%)" for (label, _), pt, ft in zip(hosts, pod_timely, fifo_timely)],
        fontsize=9.5,
    )
    ax_q.set_ylabel("Successful waits > 10 s (total, 5 seeds)", labelpad=8)
    ax_q.set_title("Tail waits under continuing limit", loc="left", weight="bold", fontsize=12.5, pad=26)
    ax_q.legend(loc="lower left", bbox_to_anchor=(-0.02, 1.01), ncols=2, frameon=False, fontsize=9.8)

    # Panel B: Qwen 0.5B long outputs grouped p95 bars (non-additive)
    stages = [("Gateway\nqueue", "queue_ms_p95"), ("Upstream\nfirst text", "upstream_ms_p95"), ("Client\nfirst text", "first_ms_p95")]
    xm = np.arange(len(stages))
    one = [repeat["long-1"][key] for _, key in stages]
    two = [repeat["long-2"][key] for _, key in stages]

    m1 = ax_m.bar(xm - width / 2, one, width, color="#262626", label="1 gateway")
    m2 = ax_m.bar(
        xm + width / 2, two, width, color="#b8b8b8", edgecolor="#3a3a3a", linewidth=0.8, label="2 gateways"
    )
    for bar, val in list(zip(m1, one)) + list(zip(m2, two)):
        label = "<1" if val < 1 else f"{val:.0f}"
        ax_m.text(bar.get_x() + bar.get_width() / 2, val + 16, label, ha="center", va="bottom", fontsize=9.8, color="#1a1a1a")
    ax_m.axhline(500, color="#666666", linestyle="--", linewidth=1.0)
    ax_m.text(0.56, 514, "500 ms target", fontsize=8.8, color="#555555", ha="center")
    ax_m.set_ylim(0, 840)
    ax_m.set_xticks(xm, [label for label, _ in stages], fontsize=9.8)
    ax_m.set_ylabel("95th percentile latency (ms)", labelpad=8)
    ax_m.set_title("Qwen 0.5B long outputs (separate p95s)", loc="left", weight="bold", fontsize=12.5, pad=26)
    ax_m.legend(loc="lower left", bbox_to_anchor=(-0.02, 1.01), ncols=2, frameon=False, fontsize=9.8)

    for ax in (ax_q, ax_m):
        ax.grid(axis="y", color="#e6e6e6", linewidth=0.8)
        ax.set_axisbelow(True)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        ax.spines["left"].set_color("#c4c4c4")
        ax.spines["bottom"].set_color("#888888")
        ax.tick_params(length=0, pad=7)

    fig.text(
        0.045,
        0.04,
        "Note: Right panel shows three separate 95th percentiles, which are not additive. Both gateway counts delivered 12/24 long replies within 500 ms.",
        size=9.5,
        color="#4a4a4a",
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    plot()
