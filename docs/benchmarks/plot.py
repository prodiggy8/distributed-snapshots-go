#!/usr/bin/env python3
# Reads pipeline.csv and scaling.txt, prints the medians as markdown tables and
# draws tradeoff.png, snapshots.png and scaling.png. Needs matplotlib.
import csv, os, re
from collections import defaultdict
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
BLUE, INK, GRID = "#2a78d6", "#333333", "#e4e4e4"
plt.rcParams.update({"font.size": 11, "axes.edgecolor": "#999999", "text.color": INK, "axes.labelcolor": INK,
                     "axes.spines.top": False, "axes.spines.right": False})


def line(ax, x, runs, title, ylabel, xlabel):
    """One dot per run, and a line through the medians."""
    for xi, r in zip(x, runs):
        ax.plot([xi] * len(r), r, "o", color=BLUE, alpha=0.25, markersize=5, markeredgewidth=0)
    ax.plot(x, [median(r) for r in runs], "-o", color=BLUE, linewidth=2, markersize=7)
    ax.set_xscale("log")
    ax.set_xticks(x, [str(v) for v in x])
    ax.minorticks_off()
    ax.set_title(title, loc="left", fontweight="bold", fontsize=12)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.set_ylim(min(0, min(map(min, runs)) * 1.1), max(map(max, runs)) * 1.08)
    ax.grid(axis="y", color=GRID)
    ax.set_axisbelow(True)


def save(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, name), dpi=160)


data = defaultdict(lambda: defaultdict(list))  # interval -> column -> one value per run
with open(os.path.join(HERE, "pipeline.csv")) as f:
    for row in csv.DictReader(f):
        for k, v in row.items():
            if k not in ("interval_ms", "run") and v:
                data[row["interval_ms"]][k].append(float(v))

xs = sorted(int(k) for k in data)
col = lambda name: [data[str(x)][name] for x in xs]
# each run is compared with the run without snapshots right next to it
overhead = [[100 * (1 - on / off) for on, off in zip(*r)] for r in zip(col("txns_per_s"), col("off_txns_per_s"))]

print("| Snapshot interval | Throughput (txns/s) | Overhead | Snapshot time (ms) | Snapshot size (bytes) | Wasted work (txns) | Recovery time (ms) |")
print("|---|---|---|---|---|---|---|")
for x, o in zip(xs, overhead):
    m = {k: median(v) for k, v in data[str(x)].items()}
    print(f"| {x} ms | {m['txns_per_s']:,.0f} | {median(o):.1f}% | {m['snapshot_ms']:.1f} | "
          f"{m['snapshot_bytes']:,.0f} | {m['wasted_txns']:,.0f} | {m['recovery_ms']:.0f} |")

every = "snapshot interval (ms)"
fig, ax = plt.subplots(1, 2, figsize=(10, 4))
line(ax[0], xs, overhead, "Overhead", "throughput lost (%)", every)
line(ax[1], xs, [[v / 1000 for v in r] for r in col("wasted_txns")], "Wasted work after a crash",
     "transactions redone (thousands)", every)
save(fig, "tradeoff.png")

fig, ax = plt.subplots(1, 3, figsize=(14, 4))
line(ax[0], xs, col("snapshot_ms"), "Snapshot time", "ms", every)
line(ax[1], xs, [[v / 1000 for v in r] for r in col("snapshot_bytes")], "Snapshot size", "kB on disk", every)
line(ax[2], xs, col("recovery_ms"), "Recovery time", "ms from the kill", every)
save(fig, "snapshots.png")

nodes = defaultdict(list)
with open(os.path.join(HERE, "scaling.txt")) as f:
    for m in re.finditer(r"nodes=(\d+)\S*\s.*?([\d.]+) us/snapshot", f.read()):
        nodes[int(m[1])].append(float(m[2]) / 1000)
print("\n| Nodes | Snapshot time (ms) |\n|---|---|")
for n in sorted(nodes):
    print(f"| {n} | {median(nodes[n]):.1f} |")
fig, ax = plt.subplots(figsize=(5.5, 4))
line(ax, sorted(nodes), [nodes[n] for n in sorted(nodes)], "Snapshot time vs cluster size", "ms", "nodes")
save(fig, "scaling.png")
