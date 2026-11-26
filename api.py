"""Small browser bridge for DropShareNow.

This HTTP layer does not implement DSNP. It only receives browser commands,
runs the existing SenderNode or ReceiverNode in a worker thread and turns their
progress callbacks into a live JSON view (hosts, links, chunks, speed, log).
"""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
import threading
import time
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from dsnp import CHUNK_SIZE, exclusive_bind, normalise_code
from receiver import ReceiverNode
from results_log import append_row
from sender import SenderNode

BASE_DIR = Path(__file__).resolve().parent
RESULTS_PATH: Path | None = BASE_DIR / "results.csv"
SPEED_WINDOW = 2.0
MAX_LOG = 500


class Job:
    def __init__(self, role: str, server: tuple[str, int], mode: str = "") -> None:
        self.id = uuid.uuid4().hex[:10]
        self.role = role
        self.mode = mode
        self.server = server
        self.status = "starting"
        self.message = "Starting"
        self.code = ""
        self.file: dict[str, object] = {}
        self.local: dict[str, object] = {}
        self.rtt_ms: float | None = None
        self.created = time.time()
        self.started: float | None = None
        self.finished: float | None = None
        self.bytes_done = 0
        self.chunks_done = 0
        self.chunks_total = 0
        self.retransmits = 0
        self.duplicates = 0
        self.forwarded = 0
        self.from_sender = 0
        self.from_peers = 0
        self.sha256 = ""
        self.verified: bool | None = None
        self.self_name = "S" if role == "sender" else ""
        self.hosts: dict[str, dict[str, object]] = {}
        self.child_map: dict[int, str] = {}
        self.p2p_links: dict[str, dict[str, object]] = {}
        self.chunk_sources: dict[int, str] = {}
        self.result: dict[str, object] = {}
        self.error = ""
        self.results_file = ""
        self.hint = ""
        self.saved = False
        self.log: deque[dict[str, object]] = deque(maxlen=MAX_LOG)
        self.samples: deque[tuple[float, int]] = deque()
        self.milestones: dict[str, int] = {}
        self.node: SenderNode | ReceiverNode | None = None
        self.lock = threading.RLock()
        self.add_host("SRV", "server", server[0], server[1], state="Connecting")

    # ----- helpers (call with lock held) -----
    def add_log(self, text: str, level: str = "info") -> None:
        self.log.append({"t": time.time(), "level": level, "text": text})

    def set_status(self, status: str, message: str) -> None:
        self.status = status
        self.message = message

    def add_host(self, name: str, role: str, ip: str, port: object, parent: str | None = None, state: str = "Waiting", is_self: bool = False) -> dict[str, object]:
        host = self.hosts.get(name)
        if host is None:
            host = {"name": name, "role": role, "ip": ip, "port": port, "parent": parent, "state": state, "chunks": None, "bytes": 0, "is_self": is_self, "_samples": deque()}
            self.hosts[name] = host
        else:
            host.update({"role": role, "ip": ip or host["ip"], "port": port or host["port"], "parent": parent, "is_self": is_self or bool(host["is_self"])})
        return host

    def ancestors(self, name: str) -> list[str]:
        result, current = [], self.hosts.get(name)
        while current is not None and current["parent"] and len(result) < len(self.hosts):
            result.append(str(current["parent"]))
            current = self.hosts.get(str(current["parent"]))
        return result

    def host_progress(self, name: str, chunks: int, byte_count: int, log: bool = True) -> None:
        host = self.hosts.get(name)
        if host is None:
            return
        host["chunks"] = chunks
        host["bytes"] = byte_count
        samples = host["_samples"]
        assert isinstance(samples, deque)
        samples.append((time.time(), byte_count))
        total = int(host.get("chunk_count")) if (self.role == "sender" and self.mode == "p2p" and host.get("chunk_count")) else self.chunks_total_per_host()
        if total and log:
            step = int(chunks * 10 / total)
            if step > self.milestones.get(name, 0) and step < 10:
                self.milestones[name] = step
                self.add_log(f"{name}: {step * 10}% ({chunks}/{total} chunks)")

    def chunks_total_per_host(self) -> int:
        return int(self.file.get("total", 0) or 0)

    def descendants(self, name: str) -> list[str]:
        result, frontier = [], [name]
        while frontier:
            current = frontier.pop()
            for host in self.hosts.values():
                if host["parent"] == current:
                    result.append(str(host["name"]))
                    frontier.append(str(host["name"]))
        return result

    def record_bytes(self, total_bytes: int) -> None:
        self.bytes_done = total_bytes
        self.samples.append((time.time(), total_bytes))

    @staticmethod
    def window_speed(samples: deque) -> float:
        now = time.time()
        while len(samples) > 2 and now - samples[0][0] > SPEED_WINDOW:
            samples.popleft()
        if len(samples) < 2:
            return 0.0
        (t0, b0), (t1, b1) = samples[0], samples[-1]
        if now - t1 > SPEED_WINDOW:
            return 0.0
        return (b1 - b0) / (t1 - t0) if t1 > t0 else 0.0

    def as_dict(self, since: int = 0) -> dict[str, object]:
        with self.lock:
            end = self.finished or time.time()
            elapsed = end - self.started if self.started else 0.0
            running = self.finished is None
            hosts = []
            for host in self.hosts.values():
                public = {key: value for key, value in host.items() if not key.startswith("_")}
                public["speed"] = self.window_speed(host["_samples"]) if running else 0.0
                hosts.append(public)
            links = [{"from": h["parent"], "to": h["name"], "chunks": h["chunks"], "total": h.get("chunk_count") if self.mode == "p2p" and h.get("chunk_count") is not None else self.chunks_total_per_host(), "speed": h["speed"], "chunk_start": h.get("chunk_start"), "chunk_end": h.get("chunk_end")} for h in hosts if h["parent"]]
            p2p_links = sorted(self.p2p_links.values(), key=lambda l: (str(l.get("direction", "")), str(l.get("from", "")), str(l.get("to", ""))))
            total_chunks = self.chunks_total_per_host()
            chunk_map = [self.chunk_sources.get(i, "") for i in range(total_chunks)] if total_chunks <= 128 else []
            log = list(self.log)
            return {
                "id": self.id, "role": self.role, "mode": self.mode, "status": self.status, "message": self.message,
                "code": self.code, "file": self.file, "local": self.local, "server": f"{self.server[0]}:{self.server[1]}",
                "rtt_ms": self.rtt_ms, "elapsed": elapsed, "bytes_done": self.bytes_done,
                "chunks_done": self.chunks_done, "chunks_total": self.chunks_total,
                "speed": self.window_speed(self.samples) if running else 0.0,
                "avg_speed": self.bytes_done / elapsed if elapsed > 0 else 0.0,
                "retransmits": self.retransmits, "duplicates": self.duplicates, "forwarded": self.forwarded,
                "from_sender": self.from_sender, "from_peers": self.from_peers,
                "sha256": self.sha256, "verified": self.verified, "self_name": self.self_name,
                "hosts": hosts, "links": links, "p2p_links": p2p_links, "chunk_map": chunk_map,
                "result": self.result, "error": self.error,
                "log": log[-200:], "finished": not running and (self.saved or self.node is None),
                "results_file": self.results_file, "hint": self.hint,
            }

    def fail(self, exc: BaseException) -> None:
        with self.lock:
            if self.status == "cancelled":
                self.error = "Stopped by user"
            else:
                self.set_status("error", "Transfer failed")
                self.error = str(exc) or type(exc).__name__
                self.hint = explain(self.error)
                self.add_log(f"ERROR: {self.error}", "error")
                if self.hint:
                    self.add_log(f"What to do: {self.hint}", "warn")
            for host in self.hosts.values():
                if host["state"] not in ("Verified", "Source", "Failed"):
                    host["state"] = "Stopped" if host["role"] != "server" else host["state"]
            self.finished = self.finished or time.time()


HINTS = [
    (("10061", "refused"), "Nothing is listening at that address. Check the server IP and port, that server.py is running on the server laptop, and (for a receiver) that the sender/parent is still running."),
    (("10060", "timed out", "timeout"), "No reply from the other laptop. Make sure both laptops are on the same Wi-Fi/hotspot, the network is set to Private, and the firewall allows TCP 5000 and 6000-6010."),
    (("10065", "10051", "unreachable"), "That IP cannot be reached. Run ipconfig on the server laptop and use its IPv4 address; both laptops must be on the same network."),
    (("10048", "address already in use", "only one usage"), "That port is already in use on this laptop. Choose another port (e.g. 6002) or stop the other transfer."),
    (("unknown code", "invalid_code"), "The share code is wrong. Copy the exact 6-character code shown on the sender."),
    (("expired",), "The code expired or that transfer already ended. Ask the sender to click Generate share code again."),
    (("session is full", "session_full"), "All receiver places are taken (or the transfer already started). The sender must set Receivers to the right number and generate a new code."),
    (("checksum",), "The received file did not match the sender's SHA-256, so it was deleted. Run the transfer again."),
    (("peer_disconnected", "closed the connection", "10053", "10054", "another receiver failed"), "A laptop in the transfer stopped or lost its network. Keep every laptop awake and connected, then start again with a new code."),
]


def explain(error: str) -> str:
    text = error.lower()
    for needles, hint in HINTS:
        if any(needle in text for needle in needles):
            return hint
    return ""


JOBS: dict[str, Job] = {}
JOBS_LOCK = threading.Lock()


def add_job(job: Job) -> None:
    with JOBS_LOCK:
        JOBS[job.id] = job


def get_job(job_id: str) -> Job | None:
    with JOBS_LOCK:
        return JOBS.get(job_id)


# ---------------------------------------------------------------- sender
def sender_progress(job: Job, name: str, value: object) -> None:
    with job.lock:
        if name == "hashing":
            job.set_status("hashing", "Computing SHA-256 of the file")
            job.add_log(f"Hashing {value['name']} (SHA-256)")
        elif name == "file":
            job.file = dict(value)
            job.sha256 = str(value["sha256"])
            job.add_log(f"File {value['name']}: {value['size']} bytes in {value['total']} chunks of 64 KiB")
        elif name == "local":
            job.local = dict(value)
            job.add_host("S", "sender", str(value["ip"]), value["port"], state="Source", is_self=True)["chunks"] = job.chunks_total_per_host()
            job.hosts["SRV"]["state"] = "Connected"
            job.set_status("connecting", "Connected to rendezvous server")
            job.add_log(f"Connected to rendezvous {job.server[0]}:{job.server[1]} from {value['ip']} (direct port {value['port']})", "ok")
        elif name == "rtt":
            job.rtt_ms = float(value)
            job.add_log(f"RTT to server: {float(value):.2f} ms (10 PING/PONG)")
        elif name == "code":
            job.code = str(value)
            job.set_status("waiting", "Waiting for receivers to join")
            job.add_log(f"FILE_OFFER accepted, share code {value}", "ok")
        elif name == "topology":
            for peer in value or []:
                if peer.get("role") == "sender" and str(job.hosts["S"]["ip"]).startswith("127."):
                    job.hosts["S"]["ip"] = str(peer["ip"])
                if peer.get("role") == "receiver":
                    host = job.add_host(str(peer["name"]), "receiver", str(peer["ip"]), peer["port"], parent=peer.get("parent"), state="Joined")
                    host["chunks"] = 0
                    if "chunk_start" in peer and "chunk_end" in peer:
                        host["chunk_start"] = int(peer["chunk_start"])
                        host["chunk_end"] = int(peer["chunk_end"])
                        host["chunk_count"] = int(peer.get("chunk_count", int(peer["chunk_end"]) - int(peer["chunk_start"])))
            if job.mode == "p2p":
                parts = []
                for p in value or []:
                    if p.get("role") == "receiver":
                        cs, ce = int(p.get("chunk_start", 0)), int(p.get("chunk_end", 0))
                        parts.append(f"{p['name']}=[{cs}..{ce - 1}] ({ce - cs})" if ce > cs else f"{p['name']}=none")
                job.add_log(f"P2P swarm chunk division: {', '.join(parts)}", "ok")
            else:
                job.add_log(f"Star topology: {len(value or []) - 1} receivers connect directly to S", "ok")
        elif name == "started":
            job.started = time.time()
            job.chunks_total = job.chunks_total_per_host() if job.mode == "p2p" else job.chunks_total_per_host() * int(value)
            job.set_status("transferring", f"START received, accepting {value} data connection(s)")
            job.add_log(f"START: sender will stream to {value} direct receiver(s)", "ok")
        elif name == "child_connected":
            index, ip, listen_port = int(value["index"]), str(value["ip"]), value.get("listen_port")
            peer_name = str(value.get("name", ""))
            match = job.hosts.get(peer_name) if peer_name else None
            if match is None:
                match = next((h for h in job.hosts.values() if h["role"] == "receiver" and h["ip"] == ip and h["port"] == listen_port and h["name"] not in job.child_map.values()), None)
            if match is None:
                match = next((h for h in job.hosts.values() if h["role"] == "receiver" and h["ip"] == ip and h["parent"] == "S" and h["name"] not in job.child_map.values()), None)
            if match is None:
                match = job.add_host(peer_name or f"R{index + 1}", "receiver", ip, listen_port, parent="S", state="Connected")
            job.child_map[index] = str(match["name"])
            match["state"] = "Receiving slice" if job.mode == "p2p" else "Receiving"
            match["chunks"] = 0
            if "chunk_start" in value and "chunk_end" in value:
                cs, ce = int(value["chunk_start"]), int(value["chunk_end"])
                match["chunk_start"] = cs
                match["chunk_end"] = ce
                match["chunk_count"] = ce - cs
                if job.mode == "p2p":
                    range_txt = f"chunks {cs}-{ce - 1} ({ce - cs})" if ce > cs else "0 chunks"
                    job.add_log(f"Data link open: S -> {match['name']} ({ip}:{value['port']}) assigned {range_txt}", "ok")
                else:
                    job.add_log(f"Data link open: S -> {match['name']} ({ip}:{value['port']})", "ok")
            else:
                job.add_log(f"Data link open: S -> {match['name']} ({ip}:{value['port']})", "ok")
        elif name == "child_progress":
            child = job.child_map.get(int(value["index"]))
            if child is None:
                return
            acked, chunk_bytes = int(value["acked"]), int(value["bytes"])
            job.host_progress(child, acked, chunk_bytes)
            if job.mode == "p2p" and "chunk_start" in value and "last_seq" in value:
                cs = int(value["chunk_start"])
                last_seq = int(value["last_seq"])
                for seq in range(cs, last_seq + 1):
                    job.chunk_sources[seq] = child
            job.chunks_done = sum(int(job.hosts[n]["chunks"] or 0) for n in job.child_map.values())
            job.record_bytes(sum(int(job.hosts[n]["bytes"] or 0) for n in job.child_map.values()))
        elif name == "retransmit":
            child = job.child_map.get(int(value["index"]), "?")
            job.retransmits += 1
            job.add_log(f"ACK timeout from {child}: resending chunks {value['from']}-{value['to']} (attempt {value['attempt']})", "warn")
        elif name == "child_done":
            child = job.child_map.get(int(value))
            if child:
                if job.mode == "p2p":
                    job.hosts[child]["state"] = "Sharing P2P"
                    job.add_log(f"{child} received its assigned slice from S (now sharing P2P with peers)", "ok")
                else:
                    job.hosts[child]["state"] = "Verified"
                    job.add_log(f"{child} confirmed DONE (SHA-256 verified)", "ok")
        elif name == "seeding_done":
            job.set_status("transferring", "Sender finished dividing chunks - peers are sharing P2P & verifying SHA-256")
            job.add_log(f"All {value['chunks']} chunks seeded across {value['receivers']} receivers (1x file upload). Waiting for P2P peer exchange & SHA-256 verification...", "ok")
        elif name == "child_error":
            child = job.child_map.get(int(value["index"]), f"child {int(value['index']) + 1}")
            if child in job.hosts:
                job.hosts[child]["state"] = "Failed"
            job.add_log(f"{child}: {value['error']}", "error")
        elif name == "done":
            job.finished = time.time()
            job.result = dict(value)
            job.hosts["S"]["state"] = "Source"
            for host in job.hosts.values():
                if host["role"] == "receiver":
                    host["state"] = "Verified"
            job.hosts["SRV"]["state"] = "Done"
            job.set_status("complete", "Transfer complete")
            job.add_log(f"Server DONE: all receivers verified in {value['seconds']:.2f} s ({value['mbps']:.1f} Mbit/s), control bytes {value['server_ctrl_bytes']}", "ok")


def save_result(job: Job, summary: dict[str, object]) -> None:
    try:
        _save_result(job, summary)
    finally:
        with job.lock:
            job.saved = True


def _save_result(job: Job, summary: dict[str, object]) -> None:
    if RESULTS_PATH is None:
        return
    with job.lock:
        if job.status != "complete":
            job.add_log(f"Not saved to {RESULTS_PATH.name}: only successful transfers are recorded", "warn")
            return
    try:
        written = append_row(RESULTS_PATH, {**summary, "source": "ui", "status": "PASS", "error": ""})
    except OSError as exc:
        with job.lock:
            job.add_log(f"Could not save results row: {exc}", "error")
        return
    with job.lock:
        job.results_file = str(written)
        if written != RESULTS_PATH:
            job.add_log(f"{RESULTS_PATH.name} is locked (open in Excel?) - row saved to {written.name} instead", "warn")
        else:
            job.add_log(f"Row saved to {written}", "ok")


def send_job(job: Job, file_path: Path, receivers: int, ack_every: int, listen_port: int) -> None:
    node = None
    try:
        node = SenderNode(job.server, file_path, receivers, ack_every=ack_every, listen_port=listen_port, progress=lambda n, v: sender_progress(job, n, v), mode=job.mode)
        job.node = node
        node.run()
    except BaseException as exc:  # noqa: BLE001 - reported to the browser
        job.fail(exc)
    finally:
        shutil.rmtree(file_path.parent, ignore_errors=True)
        if node is not None:
            save_result(job, node.summary())


# -------------------------------------------------------------- receiver
def receiver_progress(job: Job, name: str, value: object) -> None:
    with job.lock:
        if name == "local":
            job.local = dict(value)
            job.hosts["SRV"]["state"] = "Connected"
            job.set_status("connecting", "Connected to rendezvous server")
            job.add_log(f"Connected to rendezvous {job.server[0]}:{job.server[1]} from {value['ip']} (listen port {value['port']})", "ok")
        elif name == "rtt":
            job.rtt_ms = float(value)
            job.add_log(f"RTT to server: {float(value):.2f} ms (PING/PONG)")
        elif name == "info":
            job.file = dict(value)
            job.mode = str(value.get("mode", "star"))
            job.sha256 = ""
            job.set_status("waiting", "Joined - waiting for the other receivers")
            job.add_log(f"JOIN accepted: {value['name']} ({value['size']} bytes, {value['total']} chunks), mode {job.mode}", "ok")
        elif name == "topology":
            job.self_name = str(value.get("self", "ME"))
            peers = value.get("peers") or []
            if not peers:
                peers = [{"name": "S", "role": "sender", "ip": value["parent_ip"], "port": value["parent_port"], "parent": None}, {"name": job.self_name, "role": "receiver", "ip": job.local.get("ip", ""), "port": job.local.get("port"), "parent": "S"}]
            for peer in peers:
                is_self = peer["name"] == job.self_name
                ip = str(job.local.get("ip") or peer["ip"]) if is_self else str(peer["ip"])
                host = job.add_host(str(peer["name"]), str(peer["role"]), ip, peer["port"], parent=peer.get("parent"), state="Source" if peer["role"] == "sender" else "In swarm", is_self=is_self)
                if peer["role"] == "sender":
                    host["chunks"] = job.chunks_total_per_host()
                if "chunk_start" in peer and "chunk_end" in peer:
                    host["chunk_start"] = int(peer["chunk_start"])
                    host["chunk_end"] = int(peer["chunk_end"])
                    host["chunk_count"] = int(peer.get("chunk_count", int(peer["chunk_end"]) - int(peer["chunk_start"])))
            job.hosts[job.self_name]["state"] = "Connecting"
            job.hosts[job.self_name]["chunks"] = 0
            parent = job.hosts[job.self_name]["parent"]
            job.chunks_total = job.chunks_total_per_host()
            if job.mode == "p2p" and "chunk_start" in value and "chunk_end" in value:
                cs, ce = int(value["chunk_start"]), int(value["chunk_end"])
                range_txt = f"chunks {cs}-{ce - 1} ({ce - cs})" if ce > cs else "0 chunks"
                job.add_log(f"PEER_LIST: you are {job.self_name}, assigned {range_txt} from S ({value['parent_ip']}:{value['parent_port']}), sharing P2P with {value.get('children', 0)} peer(s)", "ok")
            else:
                job.add_log(f"PEER_LIST: you are {job.self_name}, parent {parent} at {value['parent_ip']}:{value['parent_port']}, children {value.get('children', 0)}", "ok")
        elif name == "parent_connected":
            job.started = time.time()
            parent = job.hosts[job.self_name]["parent"]
            job.hosts[job.self_name]["state"] = "Receiving + sharing" if job.mode == "p2p" else "Receiving"
            job.set_status("transferring", "Receiving slice from sender & exchanging with peers" if job.mode == "p2p" else "Receiving chunks")
            job.add_log(f"Data link open: {parent} ({value['ip']}:{value['port']}) -> {job.self_name}", "ok")
        elif name == "slice_done":
            cs, ce = int(value["chunk_start"]), int(value["chunk_end"])
            job.add_log(f"Received assigned slice from S: chunks {cs}-{ce - 1} ({value['from_sender']} chunks)" if ce > cs else "No direct chunks assigned from S; downloading from peers", "ok")
        elif name == "chunk":
            job.chunk_sources[int(value["seq"])] = str(value["source"])
        elif name == "p2p_link":
            key = f"{value['direction']}:{value['from']}->{value['to']}"
            prev = job.p2p_links.get(key)
            job.p2p_links[key] = dict(value)
            cs, ce = int(value.get("chunk_start", 0)), int(value.get("chunk_end", 0))
            if prev is None:
                action = "Sharing" if value["direction"] == "upload" else "Receiving"
                job.add_log(f"P2P link: {action} chunks {cs}-{ce - 1} ({value['from']} -> {value['to']})", "ok")
            elif value.get("state") == "done" and prev.get("state") != "done":
                job.add_log(f"P2P complete: {value['from']} -> {value['to']} ({value['total']} chunks)", "ok")
            other = str(value["to"] if value["direction"] == "upload" else value["from"])
            if other in job.hosts and job.hosts[other]["role"] == "receiver":
                job.hosts[other]["state"] = "Sharing P2P" if value.get("state") != "done" else "Synced"
        elif name == "progress":
            job.host_progress(job.self_name, int(value["chunks"]), int(value["bytes"]))
            job.chunks_done = int(value["chunks"])
            job.record_bytes(int(value["bytes"]))
            if int(value["duplicates"]) > job.duplicates:
                job.add_log(f"Duplicate DATA (retransmission) - re-ACKed, total {value['duplicates']}", "warn")
            job.duplicates = int(value["duplicates"])
            if int(value["forward_retransmits"]) > job.retransmits:
                job.add_log("Peer ACK timeout - window resent to peer", "warn")
            job.retransmits = int(value["forward_retransmits"])
            job.forwarded = int(value["forwarded"])
            job.from_sender = int(value.get("from_sender", 0))
            job.from_peers = int(value.get("from_peers", 0))
        elif name == "verified":
            job.sha256 = str(value["sha256"])
            job.verified = bool(value["ok"])
            job.set_status("verifying", "Verifying SHA-256")
            if value["ok"]:
                job.add_log(f"SHA-256 verified: {value['sha256']}", "ok")
            else:
                job.add_log(f"CHECKSUM MISMATCH: got {value['sha256']}, expected {value['expected']}", "error")
        elif name == "child_done":
            for descendant in job.descendants(job.self_name):
                job.hosts[descendant]["state"] = "Verified"
            job.add_log("Child confirmed DONE (its copy is verified)", "ok")
        elif name == "done":
            job.finished = time.time()
            job.hosts[job.self_name]["state"] = "Verified"
            for ancestor in job.ancestors(job.self_name):
                if job.hosts[ancestor]["role"] == "receiver":
                    job.hosts[ancestor]["state"] = "Verified"
            job.hosts["SRV"]["state"] = "Done"
            job.result = {"path": str(value)}
            job.set_status("complete", "File received and verified")
            elapsed = job.finished - (job.started or job.finished)
            job.add_log(f"Saved {value} in {elapsed:.2f} s", "ok")


def receive_job(job: Job, code: str, output_dir: Path, listen_port: int) -> None:
    node = None
    try:
        node = ReceiverNode(job.server, code, output_dir, listen_port, progress=lambda n, v: receiver_progress(job, n, v), measure_rtt=True)
        job.node = node
        node.run()
    except BaseException as exc:  # noqa: BLE001 - reported to the browser
        job.fail(exc)
    finally:
        if node is not None:
            save_result(job, node.summary())


# ------------------------------------------------------------------ HTTP
def as_int(value: object, name: str, low: int, high: int) -> int:
    try:
        number = int(str(value))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc
    if not low <= number <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return number


class ApiHandler(BaseHTTPRequestHandler):
    server_version = "DropShareNowAPI/2.0"

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self._headers()
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        if parsed.path == "/api/health":
            self._json({"ok": True})
        elif parsed.path == "/api/status":
            job = get_job(query.get("id", [""])[0])
            if job is None:
                self._json({"error": "unknown job"}, 404)
            else:
                self._json(job.as_dict())
        else:
            self._json({"error": "not found"}, 404)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        try:
            if parsed.path == "/api/send":
                self._start_send(parse_qs(parsed.query))
            elif parsed.path == "/api/receive":
                self._start_receive()
            elif parsed.path == "/api/cancel":
                self._cancel()
            else:
                self._json({"error": "not found"}, 404)
        except Exception as exc:  # noqa: BLE001 - shown in the browser
            self._json({"error": str(exc)}, 400)

    def _start_send(self, query: dict[str, list[str]]) -> None:
        field = lambda key, default: query.get(key, [default])[0]
        name = Path(unquote(field("name", ""))).name
        if not name or name in {".", ".."}:
            raise ValueError("choose a file first")
        server = (field("server", "127.0.0.1").strip(), as_int(field("port", "5000"), "server port", 1, 65535))
        receivers = as_int(field("receivers", "1"), "receivers", 1, 50)
        ack_every = as_int(field("ack_every", "1"), "ACK window", 1, 64)
        listen_port = as_int(field("listen_port", "0"), "listen port", 0, 65535)
        mode = field("mode", "star")
        if mode not in {"star", "p2p"}:
            raise ValueError("mode must be star or p2p")
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            raise ValueError("the selected file is empty")
        folder = Path(tempfile.mkdtemp(prefix="dropshare-"))
        path = folder / name
        remaining = length
        with path.open("wb") as target:
            while remaining:
                block = self.rfile.read(min(1024 * 1024, remaining))
                if not block:
                    break
                target.write(block)
                remaining -= len(block)
        if remaining:
            shutil.rmtree(folder, ignore_errors=True)
            raise ValueError("upload was interrupted")
        job = Job("sender", server, mode)
        job.add_log(f"Browser uploaded {name} ({length} bytes) to the local bridge")
        if server[0] in {"localhost", "::1"} or server[0].startswith("127."):
            job.add_log("Server IP is 127.0.0.1: the transfer still works, but the RTT is measured over loopback. For report measurements type this laptop's LAN IPv4 address (ipconfig)", "warn")
        add_job(job)
        threading.Thread(target=send_job, args=(job, path, receivers, ack_every, listen_port), daemon=True).start()
        self._json({"job_id": job.id})

    def _start_receive(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(length) or b"{}")
        server = (str(data.get("server", "127.0.0.1")).strip(), as_int(data.get("port", 5000), "server port", 1, 65535))
        code = str(data.get("code", "")).strip()
        if not code:
            raise ValueError("enter a share code")
        folder = Path(str(data.get("output") or "received")).name
        output_dir = BASE_DIR / (folder if folder not in {"", ".", ".."} else "received")
        listen_port = as_int(data.get("listen_port", 0), "listen port", 0, 65535)
        job = Job("receiver", server)
        job.code = normalise_code(code)
        job.add_log(f"Joining code {code.upper()} via {server[0]}:{server[1]}; files saved to {output_dir}")
        add_job(job)
        threading.Thread(target=receive_job, args=(job, code, output_dir, listen_port), daemon=True).start()
        self._json({"job_id": job.id})

    def _cancel(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(length) or b"{}")
        job = get_job(str(data.get("id", "")))
        if job is None:
            raise ValueError("unknown job")
        with job.lock:
            if job.finished is None:
                job.set_status("cancelled", "Stopped by user")
                job.add_log("Stopped by user - sockets closed", "warn")
        if job.node is not None and job.finished is None:
            job.node.kill()
        self._json({"ok": True})

    def _json(self, value: dict[str, object], status: int = 200) -> None:
        payload = json.dumps(value, default=str).encode("utf-8")
        self.send_response(status)
        self._headers()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def _headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")

    def log_message(self, format: str, *args: object) -> None:
        if "/api/status" not in (str(args[0]) if args else ""):
            print(f"API: {format % args}")


class BridgeServer(ThreadingHTTPServer):
    allow_reuse_address = False
    daemon_threads = True

    def server_bind(self) -> None:
        exclusive_bind(self.socket)
        super().server_bind()


def main() -> None:
    parser = argparse.ArgumentParser(description="DropShareNow browser bridge")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--results", default=str(BASE_DIR / "results.csv"), help="CSV that gets one row per transfer ('' to disable)")
    args = parser.parse_args()
    global RESULTS_PATH
    RESULTS_PATH = Path(args.results).resolve() if args.results else None
    try:
        bridge = BridgeServer((args.host, args.port), ApiHandler)
    except OSError as exc:
        raise SystemExit(f"Port {args.port} is already in use - api.py is probably already running in another terminal. Close it first. ({exc})")
    print(f"DropShareNow API listening on http://{args.host}:{args.port}  (results -> {RESULTS_PATH})", flush=True)
    bridge.serve_forever()


if __name__ == "__main__":
    main()
