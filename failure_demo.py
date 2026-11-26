"""Receiver-failure demonstration (rubric Criterion 3: failure behaviour).

Starts a star transfer with three receivers, abruptly closes the middle one
part-way through, and prints an evidence block: DSNP error code, timestamps,
whether partial files were cleaned up and whether the session was removed.

Single-machine mode (default) is a rehearsal only. For the graded demo run the
real nodes on three hosts and kill receiver 2 by hand (Ctrl+C / unplug), then
use the sender and server logs as evidence; see README "Failure demonstration".
"""

from __future__ import annotations

import argparse
import os
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path

from receiver import ReceiverNode
from sender import SenderNode
from server import RendezvousServer


def stamp() -> str:
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def main() -> None:
    parser = argparse.ArgumentParser(description="Kill the middle receiver mid-transfer")
    parser.add_argument("--size-mb", type=int, default=64)
    parser.add_argument("--kill-after", type=float, default=0.3, help="seconds after START before receiver 2 is killed")
    parser.add_argument("--mode", choices=("star", "p2p"), default="star")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        source = root / "failure.bin"
        source.write_bytes(os.urandom(args.size_mb * 1024 * 1024))
        server = RendezvousServer("127.0.0.1", 0, ttl=30)
        server.start()
        code_ready, started = threading.Event(), threading.Event()
        info: dict[str, str] = {}

        def progress(name: str, value: object) -> None:
            if name == "code":
                info["code"] = str(value)
                code_ready.set()
            elif name == "started":
                started.set()

        outcome: dict[str, object] = {}

        def run_sender() -> None:
            try:
                outcome["result"] = SenderNode(("127.0.0.1", server.port), source, 3, progress=progress, ack_timeout=2, mode=args.mode).run()
            except BaseException as exc:  # noqa: BLE001 - evidence collection
                outcome["error"] = exc
                outcome["time"] = stamp()

        sender_thread = threading.Thread(target=run_sender)
        sender_thread.start()
        code_ready.wait(10)
        nodes, errors = [], {}
        for index in range(3):
            out = root / f"receiver-{index + 1}"
            node = ReceiverNode(("127.0.0.1", server.port), info["code"], out, ack_timeout=2)
            nodes.append(node)

            def run(n=node, i=index):
                try:
                    n.run()
                except BaseException as exc:  # noqa: BLE001
                    errors[i + 1] = (stamp(), repr(exc))

            threading.Thread(target=run, daemon=True).start()
        started.wait(10)
        time.sleep(args.kill_after)
        killed_at = stamp()
        nodes[1].kill()
        print(f"[{killed_at}] receiver 2 killed (sockets closed abruptly)")
        sender_thread.join(60)
        time.sleep(1)
        print("--- evidence ---")
        if "error" in outcome:
            err = outcome["error"]
            code = getattr(err, "code", None)
            print(f"[{outcome['time']}] sender aborted: DSNP error code {int(code) if code else 'n/a'} ({getattr(code, 'name', type(err).__name__)}) - {err}")
        else:
            print("sender completed: failure was NOT detected (investigate!)")
        for number, (when, text) in sorted(errors.items()):
            print(f"[{when}] receiver {number} reported: {text}")
        leftovers = [p.name for p in root.glob("receiver-*/*.part")]
        complete = [p.parent.name + "/" + p.name for p in root.glob("receiver-*/failure*.bin")]
        print(f"partial .part files left behind: {leftovers or 'none (cleaned up)'}")
        print(f"complete files delivered: {complete or 'none'}")
        print(f"session still in server table: {info['code'] in server.sessions}")
        server.close()


if __name__ == "__main__":
    main()
