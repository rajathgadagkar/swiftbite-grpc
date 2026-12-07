#!/usr/bin/env python3
"""Generate empirical performance plots for SwiftBite gRPC."""

import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "benchmarks" / "results"
PLOTS = ROOT / "docs" / "plots"

plt.rcParams.update({
    "figure.dpi": 150,
    "axes.grid": True,
    "grid.alpha": 0.3,
    "font.size": 10,
    "axes.titlesize": 11.5,
    "axes.titleweight": "bold",
})


def main():
    PLOTS.mkdir(parents=True, exist_ok=True)
    with open(RESULTS / "order_lifecycle.csv", "r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))

    xs = [int(r["concurrent_clients"]) for r in rows]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 4.6))

    ax1.plot(xs, [float(r["rpc_throughput_s"]) for r in rows], "o-", color="#2563eb", linewidth=2, label="Total RPC/s")
    ax1.plot(xs, [float(r["order_throughput_s"]) for r in rows], "s--", color="#059669", linewidth=2, label="Full Order Lifecycles/s")
    ax1.set_title("SwiftBite Concurrent Order Throughput")
    ax1.set_xlabel("Concurrent Client/Restaurant Pairs")
    ax1.set_ylabel("Operations / Second")
    ax1.set_xticks(xs)
    ax1.legend()

    ax2.plot(xs, [float(r["place_p50_ms"]) for r in rows], "o-", color="#2563eb", linewidth=2, label="PlaceOrder p50")
    ax2.plot(xs, [float(r["place_p95_ms"]) for r in rows], "o--", color="#93c5fd", linewidth=1.8, label="PlaceOrder p95")
    ax2.plot(xs, [float(r["transition_p50_ms"]) for r in rows], "s-", color="#d97706", linewidth=2, label="UpdateStatus p50")
    ax2.plot(xs, [float(r["transition_p95_ms"]) for r in rows], "s--", color="#fcd34d", linewidth=1.8, label="UpdateStatus p95")
    ax2.set_title("SwiftBite RPC Latency (p50 & p95)")
    ax2.set_xlabel("Concurrent Client/Restaurant Pairs")
    ax2.set_ylabel("Latency (ms)")
    ax2.set_xticks(xs)
    ax2.legend(fontsize=8.5)

    fig.tight_layout()
    out = PLOTS / "swiftbite_performance.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Generated {out}")


if __name__ == "__main__":
    main()
