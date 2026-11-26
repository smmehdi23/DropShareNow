"""Summarise benchmark CSV data, write a Markdown table and create report graphs.

Groups rows by (mode, ack_every, size, receivers) so the ack_every=1 versus
ack_every=8 design-tension comparison appears in the same table and graphs.
"""

from __future__ import annotations

import argparse
import csv
import statistics
from collections import defaultdict
from pathlib import Path

from results_log import is_benchmark_sender

METRICS = ["seconds", "mbps", "rtt_ms", "sender_bytes", "sender_recv_bytes", "server_ctrl_bytes"]


def load(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as source:
        rows = [row for row in csv.DictReader(source) if row.get("status") == "PASS" and is_benchmark_sender(row)]
    for row in rows:
        if not row.get("ack_every"):
            row["ack_every"] = "1"
        row["size_mb"] = str(int(float(row["size_mb"])))
    return rows


def stats(values: list[float]) -> tuple[float, float, float, float]:
    return statistics.mean(values), min(values), max(values), statistics.stdev(values) if len(values) > 1 else 0.0


def group(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["mode"], int(row["ack_every"]), int(row["size_mb"]), int(row["receivers"]))].append(row)
    return dict(sorted(groups.items()))


def write_summary(rows: list[dict[str, str]], output: Path) -> None:
    header = ["mode", "ack_every", "size_mb", "receivers", "n"]
    for metric in METRICS:
        header += [f"{metric}_mean", f"{metric}_min", f"{metric}_max", f"{metric}_stdev"]
    with output.open("w", newline="") as target:
        writer = csv.writer(target)
        writer.writerow(header)
        for (mode, ack, size, receivers), members in group(rows).items():
            line = [mode, ack, size, receivers, len(members)]
            for metric in METRICS:
                values = [float(r[metric]) for r in members if r.get(metric) not in (None, "")]
                line += [round(v, 6) for v in stats(values)] if values else ["", "", "", ""]
            writer.writerow(line)
    # Markdown version to paste straight into the report.
    md = output.with_suffix(".md")
    with md.open("w", encoding="utf-8") as target:
        target.write("| Mode | ack_every | Size (MB) | N | n runs | Mean time (s) | Min | Max | Stdev | Mean Mbit/s | Mean RTT (ms) | Mean Sender Bytes | Sender Copies |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
        for (mode, ack, size, receivers), members in group(rows).items():
            t = stats([float(r["seconds"]) for r in members])
            m = statistics.mean(float(r["mbps"]) for r in members)
            rtt = statistics.mean(float(r["rtt_ms"]) for r in members)
            sb_vals = [float(r["sender_bytes"]) for r in members if r.get("sender_bytes") not in (None, "")]
            sb = statistics.mean(sb_vals) if sb_vals else 0.0
            copies = sb / (size * 1024 * 1024) if size else 0.0
            target.write(f"| {mode} | {ack} | {size} | {receivers} | {len(members)} | {t[0]:.3f} | {t[1]:.3f} | {t[2]:.3f} | {t[3]:.3f} | {m:.2f} | {rtt:.2f} | {sb:,.0f} | {copies:.2f} |\n")


def draw(rows: list[dict[str, str]], output_dir: Path) -> None:
    try:
        import matplotlib.pyplot as plt
    except ImportError as exc:
        raise SystemExit("Install matplotlib to draw graphs: python -m pip install matplotlib") from exc
    output_dir.mkdir(parents=True, exist_ok=True)
    groups = group(rows)
    sizes = sorted({k[2] for k in groups})
    acks = sorted({k[1] for k in groups})
    # One graph per file size: time vs receivers, one line per (mode, ack_every), with min/max bars.
    series = sorted({(k[0], k[1]) for k in groups})
    for size in sizes:
        figure, axis = plt.subplots()
        for mode, ack in series:
            pts = [(k[3], stats([float(r["seconds"]) for r in v])) for k, v in groups.items() if k[0] == mode and k[1] == ack and k[2] == size]
            if pts:
                x = [p[0] for p in pts]
                mean = [p[1][0] for p in pts]
                low = [p[1][0] - p[1][1] for p in pts]
                high = [p[1][2] - p[1][0] for p in pts]
                axis.errorbar(x, mean, yerr=[low, high], marker="o", capsize=3, label=f"{mode} (ack={ack})")
        axis.set(title=f"Transfer time vs receivers ({size} MB, mean with min/max)", xlabel="Receivers (N)", ylabel="Seconds")
        axis.set_xticks(sorted({k[3] for k in groups}))
        axis.grid(alpha=0.3)
        axis.legend()
        figure.tight_layout()
        figure.savefig(output_dir / f"time-{size}MB.png", dpi=160)
        plt.close(figure)
    # Comparison graph: throughput per receiver count for every size (ack_every=1 baseline).
    base = min(acks)
    modes = sorted({k[0] for k in groups})
    figure, axis = plt.subplots()
    for mode in modes:
        for size in sizes:
            pts = [(k[3], statistics.mean(float(r["mbps"]) for r in v)) for k, v in groups.items() if k[0] == mode and k[1] == base and k[2] == size]
            if pts:
                label = f"{size} MB ({mode})" if len(modes) > 1 else f"{size} MB"
                axis.plot(*zip(*pts), marker="o", label=label)
    axis.set(title=f"Application throughput vs receivers (ack_every={base})", xlabel="Receivers (N)", ylabel="Mbit/s (file size / time)")
    axis.grid(alpha=0.3)
    axis.legend()
    figure.tight_layout()
    figure.savefig(output_dir / "throughput.png", dpi=160)
    plt.close(figure)
    # Two-panel Star vs P2P comparison (time + sender copies uploaded) for each file size when both modes exist.
    if {"star", "p2p"}.issubset(set(modes)):
        for size in sizes:
            fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.0))
            for mode, style, label in [("star", "-o", "Client-server (Star)"), ("p2p", "--s", "Peer-to-peer (P2P)")]:
                pts_t = [(k[3], stats([float(r["seconds"]) for r in v])) for k, v in groups.items() if k[0] == mode and k[1] == base and k[2] == size]
                pts_c = [(k[3], statistics.mean(float(r["sender_bytes"]) for r in v if r.get("sender_bytes")) / (size * 1024 * 1024)) for k, v in groups.items() if k[0] == mode and k[1] == base and k[2] == size and any(r.get("sender_bytes") for r in v)]
                if pts_t:
                    ax1.errorbar([p[0] for p in pts_t], [p[1][0] for p in pts_t], yerr=[p[1][3] for p in pts_t], fmt=style, capsize=4, linewidth=2, label=label)
                if pts_c:
                    ax2.plot([p[0] for p in pts_c], [p[1] for p in pts_c], style, linewidth=2, label=label)
            xticks = sorted({k[3] for k in groups if k[2] == size})
            ax1.set(title=f"Distribution time ({size} MiB, mean ± SD)", xlabel="Number of receivers (N)", ylabel="Transfer time (s)")
            ax1.set_xticks(xticks)
            ax1.grid(alpha=0.3)
            ax1.legend()
            ax2.set(title=f"Load on the sender ({size} MiB)", xlabel="Number of receivers (N)", ylabel="File copies uploaded by sender")
            ax2.set_xticks(xticks)
            ax2.grid(alpha=0.3)
            ax2.legend()
            fig.suptitle(f"DropShareNow: Client-Server (Star) vs Peer-to-Peer (P2P) — {size} MiB", fontsize=11.5, fontweight="bold")
            fig.tight_layout()
            fig.savefig(output_dir / f"star_vs_p2p-{size}MB.png", dpi=180)
            plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="results.csv")
    parser.add_argument("--summary", default="summary.csv")
    parser.add_argument("--graphs", default="graphs")
    args = parser.parse_args()
    rows = load(Path(args.input))
    write_summary(rows, Path(args.summary))
    draw(rows, Path(args.graphs))
    print(f"summarised {len(rows)} successful runs -> {args.summary}, {Path(args.summary).with_suffix('.md')}, {args.graphs}/")


if __name__ == "__main__":
    main()
