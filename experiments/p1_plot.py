"""Publication-size grayscale comparison of the two measured quantities."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from src.p1 import CAPACITIES, RATES


def plot(folder):
    data = json.loads((folder / "summary.json").read_text())
    if data["batch"] != "surface" or data["trials"] != 350:
        raise ValueError("Requires the full surface study")
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.4))
    fig.subplots_adjust(left=0.065, right=0.985, bottom=0.245, top=0.77, wspace=0.23)
    fig.text(0.045, 0.915, "When does a second gateway help?", size=20, weight="bold")
    fig.text(
        0.045,
        0.856,
        "Five matched schedules per cell. Both lanes share a limit of 68 outstanding requests per deployment.",
        size=11,
    )
    for ax, key, title in zip(
        axes,
        ("gain", "allocation"),
        ("Extra timely replies per 100 arrivals", "Extra scheduled Pod-seconds"),
    ):
        matrix = np.array(
            [
                [data["results"][f"grid-{rate}-{cap}"][key]["mean"] for rate in RATES]
                for cap in CAPACITIES
            ]
        )
        low, high = min(0, matrix.min()), matrix.max()
        ax.imshow(
            matrix, cmap="Greys", vmin=low - (high - low) * 0.08, vmax=high * 1.16, aspect="auto"
        )
        for (i, j), value in np.ndenumerate(matrix):
            label = "0" if abs(value) < 0.005 else f"{value:.2f}"
            ax.text(
                j,
                i,
                label,
                ha="center",
                va="center",
                fontsize=10.5,
                color="white" if (value - low) / (high - low) > 0.60 else "#191919",
            )
        ax.set_xticks(range(len(RATES)), RATES)
        ax.set_yticks(range(len(CAPACITIES)), CAPACITIES)
        ax.set_xticks(np.arange(0.5, len(RATES) - 1), minor=True)
        ax.set_yticks(np.arange(0.5, len(CAPACITIES) - 1), minor=True)
        ax.grid(which="minor", color="white", linewidth=2)
        ax.set_xlabel("Arrival rate after warm-up (requests/s)", labelpad=10)
        ax.set_ylabel("Upstream slots", labelpad=9)
        ax.tick_params(which="both", length=0, pad=6)
        ax.spines[:].set_visible(False)
        ax.set_title(title, loc="left", weight="bold", pad=10)
    fig.text(
        0.045,
        0.073,
        "Left: arrivals from the actual scale request onward. Right: total allocation through drain relative to one fixed Pod.",
        size=10,
    )
    fig.text(
        0.045,
        0.029,
        "Each panel uses its own scale. Darker cells show larger values. Timely requires a first chunk within 500 ms and a complete stream.",
        size=10,
    )
    fig.savefig(folder / "surface.png", dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, nargs="?", default=Path("results/p1/surface"))
    plot(parser.parse_args().folder)
