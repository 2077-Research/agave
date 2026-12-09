#!/usr/bin/env python3
"""Plot archived LAN and WAN throughput and client-observed finality."""

from argparse import ArgumentParser
import json
from pathlib import Path

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.ticker import MultipleLocator


HERE = Path(__file__).resolve().parent
BACKGROUND = "#101923"
PANEL = "#151f2b"
GRID = "#2b394a"
TEXT = "#f1f5fa"
MUTED = "#a9b9cb"
COLORS = {"lan": "#65dfca", "wan": "#ffba81"}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument(
        "output", nargs="?", type=Path, default=HERE.parents[1] / "wan-vs-lan.png"
    )
    args = parser.parse_args()
    throughput = json.loads((HERE / "results/throughput.json").read_text())
    finality = json.loads((HERE / "results/latency.json").read_text())

    fig = Figure(figsize=(11.6, 6.0), dpi=160, facecolor=BACKGROUND)
    FigureCanvasAgg(fig)
    fig.text(.045, .875, "WAN vs. LAN", color=TEXT, fontsize=30, weight="bold")
    fig.text(
        .048, .817, "Agave finalized transfers  ·  Published LAN and WAN benchmark pairs",
        color=MUTED, fontsize=12,
    )
    for topology, x in (("lan", .828), ("wan", .907)):
        color = COLORS[topology]
        fig.text(x, .874, "●", color=color, fontsize=11)
        fig.text(x + .015, .872, topology.upper(), color=TEXT, fontsize=10, weight="bold")
    for y in (.779, .091):
        fig.add_artist(
            Line2D([.047, .954], [y, y], transform=fig.transFigure, color=GRID, linewidth=1)
        )

    fig.text(.048, .708, "SLOT TARGET", color=MUTED, fontsize=9, weight="bold")
    tps = fig.add_axes([.155, .205, .382, .43], facecolor=PANEL)
    latency = fig.add_axes([.578, .205, .376, .43], facecolor=PANEL)
    panels = (
        (tps, "Finalized throughput", "Successful transfers in finalized blocks.",
         "Thousands of finalized transfers per second", 56, 10),
        (latency, "Client-observed finality latency", "Filled dots show p50. End caps show p95.",
         "Seconds from dispatch to finalized RPC status", 6.3, 1),
    )
    for ax, title, subtitle, xlabel, limit, step in panels:
        left = ax.get_position().x0
        fig.text(left, .708, title, color=TEXT, fontsize=14, weight="bold")
        fig.text(left, .667, subtitle, color=MUTED, fontsize=9)
        ax.set(xlim=(0, limit), ylim=(len(throughput) - .45, -.55))
        ax.set_xlabel(xlabel, color=MUTED, fontsize=10, labelpad=12)
        labels = [f"{slot} ms" for slot in throughput] if ax is tps else []
        ax.set_yticks(range(len(labels)), labels)
        ax.xaxis.set_major_locator(MultipleLocator(step))
        ax.tick_params(axis="x", colors=MUTED, length=0, pad=9, labelsize=9)
        ax.tick_params(axis="y", colors=TEXT, length=0, pad=13, labelsize=10)
        for label in ax.get_yticklabels():
            label.set_weight("bold")
        for side in ("top", "left", "right"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(GRID)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color=GRID, linewidth=.8)

    for index, (slot, rates) in enumerate(throughput.items()):
        for topology, offset in (("lan", -.18), ("wan", .18)):
            y = index + offset
            color = COLORS[topology]
            rate = rates[topology]
            tps.barh(y, rate / 1000, height=.25, color=color)
            tps.text(rate / 1000 + .8, y, f"{rate:,}", color=TEXT, fontsize=8.5, va="center")

            sample = finality[slot][topology]["finality_ms"]
            p50 = sample["p50"] / 1000
            p95 = sample["p95"] / 1000
            latency.errorbar(
                p50, y, xerr=[[0], [p95 - p50]], fmt="o", color=color, capsize=3,
                markersize=6, markeredgecolor=PANEL, markeredgewidth=.8, elinewidth=1.5,
            )

    fig.text(
        .047, .045, "Latency covers successful finalized samples. The unpaced client sent at different rates on LAN and WAN.",
        color=MUTED, fontsize=9,
    )
    fig.savefig(args.output, facecolor=BACKGROUND)


if __name__ == "__main__":
    main()
