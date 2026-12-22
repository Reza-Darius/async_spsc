#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = ["matplotlib>=3.8"]
# ///
"""Generate a JPEG from the Criterion channel benchmark results.

Run `cargo bench --bench channels` followed by `uv run plot_benchmarks.py`,
or use `python3 plot_benchmarks.py` with matplotlib installed.
"""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator


ROOT = Path(__file__).resolve().parent
CAPACITIES = (1, 63, 1023)
CHANNELS = (
    ("spsc", "async_spsc", "#087E8B"),
    ("tokio_mpsc", "Tokio MPSC", "#D98B32"),
)
GROUPS = (
    ("single_thread", "Single thread"),
    ("cross_thread", "Cross thread"),
)


def read_throughput(directory):
    """Return throughput in million messages per second and its 95% CI."""
    benchmark = json.loads((directory / "benchmark.json").read_text())
    estimates = json.loads((directory / "estimates.json").read_text())
    estimate = estimates.get("slope") or estimates["mean"]
    interval = estimate["confidence_interval"]

    # Criterion durations are in nanoseconds per iteration.
    # Inverting the duration also reverses the confidence interval bounds.
    messages = benchmark["throughput"]["Elements"]
    numerator = messages * 1_000
    throughput = numerator / estimate["point_estimate"]
    lower = numerator / interval["upper_bound"]
    upper = numerator / interval["lower_bound"]
    return throughput, throughput - lower, upper - throughput


def plot(criterion_dir, output):
    results = {
        (group, channel, capacity): read_throughput(
            criterion_dir / group / channel / str(capacity) / "new"
        )
        for group, _ in GROUPS
        for channel, _, _ in CHANNELS
        for capacity in CAPACITIES
    }

    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 11,
        "text.color": "#172B38",
        "axes.labelcolor": "#435563",
        "xtick.color": "#435563",
        "ytick.color": "#435563",
    })
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5), sharex=True)
    fig.patch.set_facecolor("#FFFFFF")
    positions = range(len(CAPACITIES))
    height = 0.30
    maximum = max(value + upper for value, _, upper in results.values())
    for ax, (group, title) in zip(axes, GROUPS):
        ax.set_title(title, loc="left", fontsize=15, fontweight="bold", pad=18)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#E4EAEE", linewidth=0.8)
        ax.spines[:].set_visible(False)
        ax.tick_params(axis="both", length=0)
        ax.set_yticks(positions, [str(capacity) for capacity in CAPACITIES])
        ax.text(
            -0.02, 1.02, "Capacity", transform=ax.transAxes,
            ha="right", va="bottom", color="#435563",
        )
        ax.invert_yaxis()
        ax.set_xlim(0, maximum * 1.24)
        ax.xaxis.set_major_locator(MaxNLocator(nbins=5, min_n_ticks=4))
        ax.set_xlabel("Million messages / second", labelpad=12)

        for index, (channel, label, color) in enumerate(CHANNELS):
            estimates = [results[group, channel, capacity] for capacity in CAPACITIES]
            values, lower, upper = zip(*estimates)
            rows = [position + (index - 0.5) * height for position in positions]
            ax.barh(
                rows, values, height=height * 0.88, color=color, label=label,
                xerr=[lower, upper],
                error_kw={"ecolor": "#172B38", "capsize": 2, "elinewidth": 1},
            )
            for row, value, error in zip(rows, values, upper):
                ax.annotate(
                    f"{value:.2f}", (value + error, row),
                    xytext=(5, 0), textcoords="offset points", va="center",
                    fontsize=10,
                )

    fig.text(
        0.105, 0.94,
        "8 byte messages - Higher is better",
        color="#435563",
    )
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", bbox_to_anchor=(0.95, 0.98),
               ncols=2, frameon=False)
    fig.subplots_adjust(left=0.105, right=0.95, top=0.78, bottom=0.15, wspace=0.26)
    fig.savefig(output, dpi=220, format="jpeg", pil_kwargs={"quality": 95})
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--criterion-dir", type=Path, default=ROOT / "target" / "criterion")
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks.jpg")
    args = parser.parse_args()
    plot(args.criterion_dir, args.output)
    print(f"Saved {args.output}")
