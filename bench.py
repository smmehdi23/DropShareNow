"""DropShareNow benchmark runner.

Run the rendezvous server with --allow-fixed-codes. Receiver daemons can run
on other hosts with the receiver CLI documented in README.md.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from results_log import append_row
from sender import SenderNode


def make_file(path: Path, size_mb: int) -> None:
    if path.exists() and path.stat().st_size == size_mb * 1024 * 1024:
        return
    block = os.urandom(1024 * 1024)
    with path.open("wb") as target:
        for _ in range(size_mb):
            target.write(block)


def run(args: argparse.Namespace) -> None:
    path = Path(args.workdir) / "benchmark.bin"
    for size_mb in args.sizes:
        make_file(path, size_mb)
        for receiver_count in range(1, args.max_receivers + 1):
            for trial in range(1, args.trials + 1):
                # receiver daemons are started with this same fixed code
                node = SenderNode((args.server, args.port), path, receiver_count, args.ack_every, args.listen_port, fixed_code=args.code, mode=args.mode)
                try:
                    node.run()
                except Exception as exc:
                    print(f"FAIL size={size_mb}MB N={receiver_count} trial={trial} (not saved, repeat this trial): {exc}")
                    continue
                row = {**node.summary(), "source": "bench", "size_mb": size_mb, "trial": trial, "status": "PASS"}
                written = append_row(args.results, row)
                print(f"PASS size={size_mb}MB N={receiver_count} trial={trial} seconds={row['seconds']:.3f} -> {written}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run DropShareNow measurements")
    parser.add_argument("--server", required=True)
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--workdir", default=".")
    parser.add_argument("--results", default="results.csv")
    parser.add_argument("--sizes", type=int, nargs="+", default=[1, 10, 100])
    parser.add_argument("--max-receivers", type=int, default=4)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--ack-every", type=int, default=1)
    parser.add_argument("--listen-port", type=int, default=0)
    parser.add_argument("--code", default="BENCH01", help="fixed code the receiver daemons use")
    parser.add_argument("--mode", choices=("star", "p2p"), default="star")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
