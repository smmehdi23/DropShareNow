"""Sustainability arithmetic from the group's OWN measurements (rubric Criterion 4).

Reads results.csv produced by bench.py and quantifies bytes saved by two design
choices, then projects to a user population. Every assumption is a command-line
argument and is printed, so the report can state it honestly.

  1. No-relay design: file bytes go sender->receiver directly; the rendezvous
     server only carries control bytes. Saving = 1 - server_ctrl / (N * F)
     compared with a relay server that would receive F and resend N*F.
  2. Cumulative ACKs: ack_every=8 versus ack_every=1 (needs both in results.csv).
"""

from __future__ import annotations

import argparse
import csv
import statistics
from pathlib import Path

from results_log import is_benchmark_sender


def mean(rows, key):
    values = [float(r[key]) for r in rows if r.get(key) not in (None, "")]
    return statistics.mean(values) if values else float("nan")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="results.csv")
    p.add_argument("--size-mb", type=int, default=10, help="file size from your measurements to use")
    p.add_argument("--receivers", type=int, default=3)
    p.add_argument("--users", type=int, default=100000, help="ASSUMPTION: number of users")
    p.add_argument("--transfers-per-user-per-year", type=int, default=50, help="ASSUMPTION")
    p.add_argument("--kwh-per-gb", type=float, default=None, help="ASSUMPTION: network energy intensity; cite a source")
    a = p.parse_args()

    with Path(a.input).open(newline="", encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if r["status"] == "PASS" and is_benchmark_sender(r) and int(float(r["size_mb"])) == a.size_mb and int(r["receivers"]) == a.receivers]
    if not rows:
        raise SystemExit("no matching PASS rows in results.csv: run bench.py first (no values are invented)")
    for r in rows:
        r.setdefault("ack_every", "1")
    f_bytes = a.size_mb * 1024 * 1024
    by_ack = {}
    for r in rows:
        by_ack.setdefault(int(r.get("ack_every") or 1), []).append(r)

    print(f"Using {len(rows)} measured runs: {a.size_mb} MB file, N={a.receivers}\n")
    ctrl = mean(rows, "server_ctrl_bytes")
    relay = (1 + a.receivers) * f_bytes  # server would receive F once and send N copies... counted as F in + N*F out
    print("1) Direct transfer vs relaying through the server")
    print(f"   measured server control bytes per session : {ctrl:,.0f}")
    print(f"   bytes a relay server would handle (F + N*F): {relay:,}")
    print(f"   saving at the server                       : {100 * (1 - ctrl / relay):.4f} %")
    print(f"   control overhead vs payload (ctrl / N*F)   : {100 * ctrl / (a.receivers * f_bytes):.5f} %\n")

    print("2) Cumulative ACK window")
    if 1 in by_ack and len(by_ack) > 1:
        base = mean(by_ack[1], "sender_recv_bytes")
        for ack, members in sorted(by_ack.items()):
            if ack == 1:
                continue
            m = mean(members, "sender_recv_bytes")
            print(f"   ack_every={ack}: ACK bytes received by sender {m:,.0f} vs {base:,.0f} at ack_every=1 -> saving {100 * (1 - m / base):.1f} %")
            tb, tm = mean(by_ack[1], "seconds"), mean(members, "seconds")
            print(f"   transfer time {tm:.3f}s vs {tb:.3f}s ({100 * (1 - tm / tb):+.1f} % change)")
    else:
        print("   need runs with --ack-every 1 AND --ack-every 8 in results.csv")

    total = mean(rows, "sender_bytes")
    per_year = a.users * a.transfers_per_user_per_year
    print("\n3) Projection (ASSUMPTIONS - state them in the report)")
    print(f"   users={a.users:,}, transfers/user/year={a.transfers_per_user_per_year}, receivers/transfer={a.receivers}, file={a.size_mb} MB")
    sender_total = per_year * total
    print(f"   sender upload per transfer (measured)      : {total:,.0f} bytes")
    print(f"   sender upload per year                     : {sender_total / 1e12:,.2f} TB")
    print(f"   control traffic per year (measured ctrl)   : {per_year * ctrl / 1e9:,.2f} GB")
    print(f"   traffic avoided at a relay server per year : {per_year * (relay - ctrl) / 1e12:,.2f} TB")
    if a.kwh_per_gb is not None:
        print(f"   energy avoided at {a.kwh_per_gb} kWh/GB       : {per_year * (relay - ctrl) / 1e9 * a.kwh_per_gb / 1000:,.1f} MWh/year")
    else:
        print("   (pass --kwh-per-gb with a cited source to convert to energy)")
    print("\nLimitations: LAN bytes, uniform file size, no retransmissions counted beyond measured runs, energy factor varies widely by source.")


if __name__ == "__main__":
    main()
