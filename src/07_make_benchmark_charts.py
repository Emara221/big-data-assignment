"""Generate summary benchmark charts from results/*/metrics.json into report/figures/."""
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
RES = ROOT / "results"
FIG = ROOT / "report" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"figure.dpi": 150, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})


def main():
    m1 = json.loads((RES / "01_ingest" / "metrics.json").read_text())
    m2 = json.loads((RES / "02_csv_vs_parquet" / "metrics.json").read_text())
    m6 = json.loads((RES / "06_optimization" / "metrics.json").read_text())

    # 1) CSV vs Parquet query latency + Codec storage/read comparison
    fig, ax = plt.subplots(1, 2, figsize=(11.5, 3.8))
    qs = m2["queries"]
    labels = ["Q1\n(full, 2 cols)", "Q2\n(year=2023)", "Q3\n(violations)", "Q4\n(>=2020 Fail)"]
    x = np.arange(len(labels))
    w = 0.36
    csv_t = [q["csv_median_s"] for q in qs]
    pq_t = [q["parquet_median_s"] for q in qs]
    ax[0].bar(x - w / 2, csv_t, w, label="CSV (347.9 MB)", color="#d1495b")
    ax[0].bar(x + w / 2, pq_t, w, label="Parquet Snappy (105.4 MB)", color="#2e4057")
    for i, q in enumerate(qs):
        ax[0].text(x[i] + w / 2, pq_t[i] + 0.3, f"{q['speedup_x']:.1f}x", ha="center", fontsize=8, fontweight="bold")
    ax[0].set_xticks(x); ax[0].set_xticklabels(labels)
    ax[0].set_ylabel("Median latency (s)"); ax[0].set_title("CSV vs. Partitioned Parquet Query Time")
    ax[0].legend(fontsize=8)

    codecs = m1["codecs"]
    c_names = [c["codec"] for c in codecs]
    c_mb = [c["size_mb"] for c in codecs]
    c_scan = [c["scan_median_s"] for c in codecs]
    ax1 = ax[1]
    bars = ax1.bar(c_names, c_mb, color="#4c9f70", alpha=0.85, label="Size (MB)")
    ax1.set_ylabel("Storage size (MB)", color="#2e6f49")
    ax1.set_title("Parquet Compression Codecs (Size vs. Full-Scan Time)")
    for b, mb in zip(bars, c_mb):
        ax1.text(b.get_x() + b.get_width() / 2, mb + 5, f"{mb:.1f}", ha="center", fontsize=8)
    ax2 = ax1.twinx()
    ax2.spines["top"].set_visible(False)
    ax2.plot(c_names, c_scan, color="#d1495b", marker="o", linewidth=2, label="Full scan (s)")
    ax2.set_ylabel("Full-scan median time (s)", color="#d1495b")
    ax2.set_ylim(0, max(c_scan) * 1.35)
    fig.tight_layout(); fig.savefig(FIG / "csv_parquet_codecs.png"); plt.close(fig)

    # 2) Optimization experiments before vs after
    exps = [
        ("O1 Partition\npruning", m6["O1"][0]["median_s"], m6["O1"][1]["median_s"]),
        ("O2 Caching\n(4 queries)", m6["O2"]["uncached"]["median_s"], m6["O2"]["cached"]["median_s"]),
        ("O3 Broadcast\njoin (1M x 110)", m6["O3"][0]["median_s"], m6["O3"][1]["median_s"]),
        ("O4 Compaction\n(400 -> 1 file)", m6["O4"]["before"]["median_s"], m6["O4"]["after"]["median_s"]),
    ]
    fig, ax = plt.subplots(figsize=(8.2, 3.5))
    x = np.arange(len(exps))
    bef = [e[1] for e in exps]
    aft = [e[2] for e in exps]
    ax.bar(x - w / 2, bef, w, label="Before", color="#c97b63")
    ax.bar(x + w / 2, aft, w, label="After", color="#2e4057")
    for i, (_, b, a) in enumerate(exps):
        ax.text(x[i] + w / 2, a + 0.18, f"{b / a:.1f}x", ha="center", fontsize=8.5, fontweight="bold")
    ax.set_xticks(x); ax.set_xticklabels([e[0] for e in exps])
    ax.set_ylabel("Median latency (s)"); ax.set_title("Query Optimization Experiments (Before vs. After)")
    ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(FIG / "optimizations.png"); plt.close(fig)
    print("Saved benchmark charts to", FIG)


if __name__ == "__main__":
    main()
