"""One CSV row per transfer, shared by bench.py, api.py and the sender/receiver CLIs.

Rows are written from the node's own point of view (role = sender or receiver).
plot.py and sustainability.py only analyse rows with source=bench and role=sender.
"""

from __future__ import annotations

import csv
import threading
from datetime import datetime, timezone
from pathlib import Path

FIELDS = [
    "timestamp", "source", "role", "status", "error", "code", "mode",
    "file_name", "file_bytes", "size_mb", "sha256", "verified", "chunk_size", "chunks_total", "chunks_done",
    "receivers", "trial", "ack_every", "seconds", "mbps", "mb_per_s", "rtt_ms",
    "sender_bytes", "sender_recv_bytes", "server_ctrl_bytes", "retransmits", "duplicates", "forwarded",
    "server", "local_ip", "local_port", "node", "parent", "peers", "receiver_chunks", "saved_path",
]

_LOCK = threading.Lock()


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def append_row(path: str | Path, row: dict[str, object]) -> Path:
    """Append a row, upgrading an older header in place. Returns the file actually written.

    If the CSV is locked (e.g. open in Excel) the row goes to a sibling
    ``<name>.pending.csv`` instead of being lost.
    """
    target = Path(path)
    row = {key: _cell(row.get(key)) for key in FIELDS}
    row["timestamp"] = row["timestamp"] or now()
    with _LOCK:
        try:
            _write(target, row)
            return target
        except PermissionError:
            fallback = target.with_name(target.stem + ".pending.csv")
            _write(fallback, row)
            return fallback


def _write(target: Path, row: dict[str, object]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and target.stat().st_size:
        with target.open(newline="", encoding="utf-8") as source:
            reader = csv.DictReader(source)
            header = reader.fieldnames or []
            old_rows = list(reader) if header != FIELDS else None
        if old_rows is not None:
            with target.open("w", newline="", encoding="utf-8") as output:
                writer = csv.DictWriter(output, fieldnames=FIELDS, extrasaction="ignore", restval="")
                writer.writeheader()
                defaults = {"source": "bench", "role": "sender"}
                for old in old_rows:
                    writer.writerow({key: old.get(key) or defaults.get(key, "") for key in FIELDS})
        with target.open("a", newline="", encoding="utf-8") as output:
            csv.DictWriter(output, fieldnames=FIELDS, extrasaction="ignore").writerow(row)
    else:
        with target.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=FIELDS, extrasaction="ignore")
            writer.writeheader()
            writer.writerow(row)


def _cell(value: object) -> object:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return round(value, 6)
    return value


def is_benchmark_sender(row: dict[str, str]) -> bool:
    return (row.get("source") or "bench") == "bench" and (row.get("role") or "sender") == "sender"
