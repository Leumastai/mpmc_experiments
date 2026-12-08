#!/usr/bin/env python3
"""Generate publication-quality charts from queue benchmark results."""

import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

RESULTS_JSON = Path("results/benchmark_results.json")
OUTPUT_DIR = Path("results")

def load_data():
    if not RESULTS_JSON.exists():
        print(f"[ERROR] {RESULTS_JSON} not found. Please run ./run_benchmarks first.")
        return []
    with open(RESULTS_JSON, "r") as f:
        return json.load(f)

def plot_single_lane(data):
    """Regime 1: Single lane 1P:1C baseline."""
    regime_1 = [d for d in data if d["producers"] == 1 and d["consumers"] == 1 and d["workload"] == "SteadyStream"]
    if not regime_1:
        return

    queues = [d["queue"] for d in regime_1]
    mops = [d["throughput_mops"] for d in regime_1]
    p99 = [d.get("p99_ns", 0) for d in regime_1]

    fig, ax1 = plt.subplots(figsize=(8, 5))
    color = "tab:blue"
    bars = ax1.bar(queues, mops, color=color, alpha=0.8, width=0.45, label="Throughput (Mops/s)")
    ax1.set_ylabel("Throughput (Million ops/sec)", color=color, fontsize=12)
    ax1.tick_params(axis="y", labelcolor=color)
    ax1.set_title("Single-Lane Baseline (1P : 1C) - Hardware Ceiling", fontsize=14, fontweight="bold")
    ax1.grid(axis="y", linestyle="--", alpha=0.5)

    for bar in bars:
        h = bar.get_height()
        ax1.annotate(f"{h:.2f} M", xy=(bar.get_x() + bar.get_width() / 2, h),
                     xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontweight="bold")

    # Secondary axis for p99 latency
    ax2 = ax1.twinx()
    color2 = "tab:red"
    ax2.plot(queues, p99, color=color2, marker="o", linewidth=2.5, markersize=8, label="p99 Latency (ns)")
    ax2.set_ylabel("p99 Latency (ns - log scale)", color=color2, fontsize=12)
    ax2.set_yscale("log")
    ax2.tick_params(axis="y", labelcolor=color2)

    for i, txt in enumerate(p99):
        ax2.annotate(f"{int(txt)} ns", (queues[i], p99[i]), textcoords="offset points", xytext=(0, 10), ha="center", color=color2, fontweight="bold")

    fig.tight_layout()
    out_path = OUTPUT_DIR / "regime1_single_lane.png"
    plt.savefig(out_path, dpi=300)
    plt.close()
    print(f"[SAVED] {out_path}")

def plot_scaling(data):
    """Regime 5: Symmetric scaling 2P:2C, 4P:4C, 6P:6C, 8P:8C."""
    scaling_data = [d for d in data if d["producers"] == d["consumers"] and d["workload"] == "SteadyStream"]
    if not scaling_data:
        return

    threads = sorted(list(set(d["producers"] for d in scaling_data)))
    lf_mops = []
    lb_mops = []

    for t in threads:
        lf = next((d["throughput_mops"] for d in scaling_data if d["queue"] == "MPMC_LF" and d["producers"] == t), 0)
        lb = next((d["throughput_mops"] for d in scaling_data if d["queue"] == "MPMC_LB" and d["producers"] == t), 0)
        lf_mops.append(lf)
        lb_mops.append(lb)

    labels = [f"{t}P:{t}C ({t*2}T)" for t in threads]
    x = np.arange(len(threads))
    width = 0.35

    fig, ax = plt.subplots(figsize=(9, 5.5))
    rects1 = ax.bar(x - width/2, lf_mops, width, label="MPMC Lock-Free (Vyukov)", color="#1f77b4", alpha=0.9)
    rects2 = ax.bar(x + width/2, lb_mops, width, label="MPMC Lock-Based (std::mutex)", color="#ff7f0e", alpha=0.9)

    ax.set_ylabel("Throughput (Million ops/sec)", fontsize=12)
    ax.set_title("Symmetric Scaling Across Cores (MPMC LF vs MPMC LB)", fontsize=14, fontweight="bold")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=11)
    ax.legend(fontsize=11)
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    for bar in rects1:
        h = bar.get_height()
        ax.annotate(f"{h:.2f}", xy=(bar.get_x() + bar.get_width() / 2, h), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=9)
    for bar in rects2:
        h = bar.get_height()
        ax.annotate(f"{h:.2f}", xy=(bar.get_x() + bar.get_width() / 2, h), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=9)

    fig.tight_layout()
    out_path = OUTPUT_DIR / "regime5_symmetric_scaling.png"
    plt.savefig(out_path, dpi=300)
    plt.close()
    print(f"[SAVED] {out_path}")

def plot_fan_in_out(data):
    """Regime 3 & 4: Contention Fan-In vs Fan-Out."""
    contested = [d for d in data if (d["producers"] != d["consumers"]) and d["workload"] == "SteadyStream"]
    if not contested:
        return

    labels = []
    lf_mops = []
    lb_mops = []

    configs = [
        ("Fan-In 4P:1C", 4, 1),
        ("Fan-In 8P:2C", 8, 2),
        ("Fan-Out 1P:4C", 1, 4),
        ("Fan-Out 2P:8C", 2, 8),
    ]

    for label, p, c in configs:
        lf = next((d for d in contested if d["queue"] == "MPMC_LF" and d["producers"] == p and d["consumers"] == c), None)
        lb = next((d for d in contested if d["queue"] == "MPMC_LB" and d["producers"] == p and d["consumers"] == c), None)
        if lf and lb:
            labels.append(label)
            lf_mops.append(lf["throughput_mops"])
            lb_mops.append(lb["throughput_mops"])

    x = np.arange(len(labels))
    width = 0.35

    fig, ax = plt.subplots(figsize=(10, 5.5))
    r1 = ax.bar(x - width/2, lf_mops, width, label="MPMC Lock-Free", color="#2ca02c", alpha=0.9)
    r2 = ax.bar(x + width/2, lb_mops, width, label="MPMC Lock-Based", color="#d62728", alpha=0.9)

    ax.set_ylabel("Throughput (Million ops/sec)", fontsize=12)
    ax.set_title("Asymmetric Contention: Fan-In vs Fan-Out", fontsize=14, fontweight="bold")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=11)
    ax.legend(fontsize=11)
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    for bar in r1:
        h = bar.get_height()
        ax.annotate(f"{h:.2f} M", xy=(bar.get_x() + bar.get_width() / 2, h), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=9)
    for bar in r2:
        h = bar.get_height()
        ax.annotate(f"{h:.2f} M", xy=(bar.get_x() + bar.get_width() / 2, h), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=9)

    fig.tight_layout()
    out_path = OUTPUT_DIR / "regimes_contention_fan_in_out.png"
    plt.savefig(out_path, dpi=300)
    plt.close()
    print(f"[SAVED] {out_path}")

def plot_latency_tail(data):
    """Latency distribution: p50 vs p99 vs p99.9."""
    items = [d for d in data if d["workload"] == "SteadyStream" and (
        (d["queue"] == "SPSC_LF" and d["producers"] == 1 and d["consumers"] == 1) or
        (d["queue"] in ["MPMC_LF", "MPMC_LB"] and d["producers"] == 4 and d["consumers"] == 4)
    )]
    if not items:
        return

    labels = [f"{d['queue']}\n({d['producers']}P:{d['consumers']}C)" for d in items]
    p50 = [d.get("p50_ns", 0) for d in items]
    p99 = [d.get("p99_ns", 0) for d in items]
    p99_9 = [d.get("p99_9_ns", 0) for d in items]

    x = np.arange(len(labels))
    width = 0.25

    fig, ax = plt.subplots(figsize=(9, 5.5))
    ax.bar(x - width, p50, width, label="p50 (Median)", color="#3498db")
    ax.bar(x, p99, width, label="p99 (Tail)", color="#f39c12")
    ax.bar(x + width, p99_9, width, label="p99.9 (Extreme Tail)", color="#e74c3c")

    ax.set_ylabel("Latency (nanoseconds - log scale)", fontsize=12)
    ax.set_yscale("log")
    ax.set_title("Latency Distribution (p50 vs p99 vs p99.9)", fontsize=14, fontweight="bold")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=11)
    ax.legend(fontsize=11)
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    fig.tight_layout()
    out_path = OUTPUT_DIR / "latency_percentiles.png"
    plt.savefig(out_path, dpi=300)
    plt.close()
    print(f"[SAVED] {out_path}")

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    data = load_data()
    if not data:
        return
    plot_single_lane(data)
    plot_scaling(data)
    plot_fan_in_out(data)
    plot_latency_tail(data)
    print("[SUCCESS] All benchmark visualization plots generated in results/")

if __name__ == "__main__":
    main()
