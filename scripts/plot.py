#!/usr/bin/env python3
"""Plot load generator CSV files.

Usage: python scripts/plot.py [-o out.png] run1.csv [run2.csv ...]

Each file is one run, labelled by its file name. The figure has three panels:
latency over the run, the latency tail by percentile, and responses per second.
Needs matplotlib.
"""

import argparse
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def load(path):
    rows = []
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            rows.append((float(row["due_ms"]) / 1000, int(row["status"]), float(row["latency_ms"])))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="+", help="CSV files written by loadgen -csv")
    parser.add_argument("-o", "--out", default="latency.png", help="output image (default latency.png)")
    args = parser.parse_args()

    fig, (over_time, tail, rate) = plt.subplots(3, 1, figsize=(10, 12))

    for path in args.files:
        label = os.path.splitext(os.path.basename(path))[0]
        rows = load(path)
        ok = [(t, lat) for t, status, lat in rows if status == 200]
        failed = [(t, lat) for t, status, lat in rows if status != 200]

        points = over_time.scatter([t for t, _ in ok], [lat for _, lat in ok], s=2, alpha=0.4, label=label)
        if failed:
            over_time.scatter([t for t, _ in failed], [lat for _, lat in failed], s=12, marker="x",
                              color=points.get_facecolor()[0], label=f"{label} (not 200)")

        # Percentile on a log scale of 1 - p, so p99 and p99.9 get as much room as p50.
        latencies = sorted(lat for _, lat in ok)
        n = len(latencies)
        if n:
            xs = [1 / (1 - i / n) for i in range(n)]
            tail.plot(xs, latencies, label=label)

        # Responses per second, bucketed by the second each request was due.
        if rows:
            seconds = int(max(t for t, _, _ in rows)) + 1
            per_sec = [0] * seconds
            for t, _ in ok:
                per_sec[int(t)] += 1
            # Repeat the last value so the final second is drawn as a full step.
            rate.step(range(seconds + 1), per_sec + per_sec[-1:], where="post", label=label)

    over_time.set(xlabel="time into run (s)", ylabel="latency (ms)", yscale="log", title="Latency over the run")
    over_time.legend(markerscale=4)

    ticks = [2, 10, 100, 1000, 10000]
    tail.set(xscale="log", xlabel="percentile", ylabel="latency (ms)", title="Latency by percentile")
    tail.set_xticks(ticks, ["p50", "p90", "p99", "p99.9", "p99.99"])
    tail.set_xlim(1, ticks[-1])
    tail.grid(True, which="major", alpha=0.3)
    tail.legend()

    rate.set(xlabel="time into run (s)", ylabel="200 responses / s", title="200 responses per second, by when the request was due")
    rate.legend()

    fig.tight_layout()
    fig.savefig(args.out, dpi=120)
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
