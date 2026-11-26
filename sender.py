"""DropShareNow sender node."""

from __future__ import annotations

import hashlib
import argparse
import socket
import threading
import time
from pathlib import Path
from typing import Callable, Optional

from dsnp import ACK_TIMEOUT, CHUNK_SIZE, MAX_RETRIES, Connection, DSNPError, ErrorCode, MessageType, json_payload, open_listener

Progress = Callable[[str, object], None]


class SenderNode:
    def __init__(self, server: tuple[str, int], path: str | Path, receivers: int = 1, ack_every: int = 1, listen_port: int = 0, fixed_code: str | None = None, progress: Progress | None = None, ack_timeout: float = ACK_TIMEOUT, mode: str = "star"):
        self.server_address = server
        self.path = Path(path)
        if mode not in {"star", "p2p"}:
            raise ValueError("mode must be star or p2p")
        self.mode = mode
        self.receiver_count = receivers
        self.ack_every = ack_every
        self.listen_port = listen_port
        self.fixed_code = fixed_code
        self._user_progress = progress or (lambda _name, _value: None)
        self.ack_timeout = ack_timeout
        self.code = ""
        self.local_ip = ""
        self.rtt_ms: float | None = None
        self.peers: list[dict[str, object]] = []
        self.retransmits = 0
        self.child_acked: dict[int, int] = {}
        self.result: dict[str, object] = {}
        self.started_at: float | None = None
        self.ended_at: float | None = None
        self.stats_lock = threading.Lock()
        self.abort = threading.Event()
        self.listener: socket.socket | None = None
        self.server_connection: Connection | None = None
        self.children: list[Connection] = []
        self.child_info: list[dict[str, object]] = []
        self.total = 0
        self.size = 0
        self.digest = ""

    def progress(self, name: str, value: object) -> None:
        with self.stats_lock:
            if name == "local":
                self.local_ip = str(value["ip"])
            elif name == "rtt":
                self.rtt_ms = float(value)
            elif name == "code":
                self.code = str(value)
            elif name == "topology":
                self.peers = list(value or [])
                me = next((p for p in self.peers if p.get("role") == "sender"), None)
                if me and self.local_ip.startswith("127."):
                    self.local_ip = str(me["ip"])
            elif name == "started":
                self.started_at = time.perf_counter()
            elif name == "retransmit":
                self.retransmits += 1
            elif name == "child_progress":
                self.child_acked[int(value["index"])] = int(value["acked"])
            elif name == "done":
                self.result = dict(value)
        self._user_progress(name, value)

    def summary(self) -> dict[str, object]:
        """Everything known about this transfer, also after a failure (one results.csv row)."""
        with self.stats_lock:
            names = {}
            for info in self.child_info:
                peer = next((p for p in self.peers if p.get("role") == "receiver" and p.get("ip") == info["ip"] and p.get("port") == info.get("listen_port") and p["name"] not in names.values()), None)
                names[int(info["index"])] = str(peer["name"]) if peer else f"C{int(info['index']) + 1}"
            receiver_chunks = ";".join(
                f"{names.get(i, f'C{i + 1}')}={acked}/{(int(self.child_info[i]['chunk_end']) - int(self.child_info[i]['chunk_start'])) if i < len(self.child_info) and 'chunk_end' in self.child_info[i] else self.total}"
                for i, acked in sorted(self.child_acked.items())
            )
            elapsed = (self.ended_at or time.perf_counter()) - self.started_at if self.started_at else None
            seconds = self.result.get("seconds", elapsed)
            chunks_done = sum(self.child_acked.values()) if self.mode == "p2p" else min((self.child_acked.get(i, 0) for i in range(len(self.children))), default=0)
            return {
                "role": "sender", "code": self.code, "mode": self.mode, "file_name": self.path.name, "file_bytes": self.size,
                "size_mb": round(self.size / (1024 * 1024), 3), "sha256": self.digest, "chunk_size": CHUNK_SIZE,
                "chunks_total": self.total,
                "chunks_done": chunks_done,
                "receivers": self.receiver_count, "ack_every": self.ack_every,
                "seconds": seconds, "mbps": self.result.get("mbps"),
                "mb_per_s": (self.size / (1024 * 1024) / seconds) if self.result and seconds else None,
                "rtt_ms": self.rtt_ms, "sender_bytes": sum(c.bytes_sent for c in self.children),
                "sender_recv_bytes": sum(c.bytes_received for c in self.children), "server_ctrl_bytes": self.result.get("server_ctrl_bytes"),
                "retransmits": self.retransmits, "server": f"{self.server_address[0]}:{self.server_address[1]}",
                "local_ip": self.local_ip, "local_port": self.listen_port, "node": "S", "peers": format_peers(self.peers),
                "receiver_chunks": receiver_chunks, "verified": bool(self.result) or None,
            }

    def run(self) -> dict[str, object]:
        try:
            return self._run()
        finally:
            self.ended_at = time.perf_counter()

    def _run(self) -> dict[str, object]:
        self.progress("hashing", {"name": self.path.name})
        self._prepare_file()
        self.progress("file", {"name": self.path.name, "size": self.size, "sha256": self.digest, "total": self.total, "mode": self.mode, "ack_every": self.ack_every})
        self._open_listener()
        try:
            self.server_connection = Connection.connect(self.server_address)
            self.progress("local", {"ip": self.server_connection.sock.getsockname()[0], "port": self.listen_port})
            self.server_connection.send_json(MessageType.HELLO, {"role": "sender"})
            self._expect_hello()
            rtt_ms = self._measure_rtt()
            self.progress("rtt", rtt_ms)
            offer = {"name": self.path.name, "size": self.size, "sha256": self.digest, "mode": self.mode, "receivers": self.receiver_count, "ack_every": self.ack_every, "listen_port": self.listen_port}
            if self.fixed_code:
                offer["fixed_code"] = self.fixed_code
            self.server_connection.send_json(MessageType.FILE_OFFER, offer)
            message, data = self.server_connection.receive_json(first_timeout=30)
            if message.message_type == MessageType.ERROR:
                self._raise_error(data)
            if message.message_type != MessageType.CODE:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "expected CODE")
            code = str(data["code"])
            self.progress("code", code)
            message, data = self.server_connection.receive_json(first_timeout=600)
            if message.message_type == MessageType.ERROR:
                self._raise_error(data)
            if message.message_type != MessageType.START:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "expected START")
            started = time.perf_counter()
            child_count = int(data["children"])
            self.progress("topology", data.get("peers", []))
            self.progress("started", child_count)
            self._accept_children(child_count)
            results: list[BaseException] = []
            threads = [
                threading.Thread(
                    target=self._stream_child,
                    args=(child, index, int(self.child_info[index]["chunk_start"]), int(self.child_info[index]["chunk_end"]), results),
                    daemon=True,
                )
                for index, child in enumerate(self.children)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            if results:
                error = results[0]
                self._send_server_error(error)
                raise error
            if self.mode == "p2p":
                self.progress("seeding_done", {"chunks": self.total, "receivers": self.receiver_count})
            self.server_connection.send_json(MessageType.DONE, {"ok": True})
            done_message, done_data = self.server_connection.receive_json(first_timeout=300)
            if done_message.message_type == MessageType.ERROR:
                self._raise_error(done_data)
            if done_message.message_type != MessageType.DONE:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "expected server DONE")
            seconds = time.perf_counter() - started
            result = {"code": code, "seconds": seconds, "mbps": (self.size * 8 / seconds / 1_000_000) if seconds else 0, "rtt_ms": rtt_ms, "ack_every": self.ack_every, "sender_bytes": sum(child.bytes_sent for child in self.children), "sender_recv_bytes": sum(child.bytes_received for child in self.children), "server_ctrl_bytes": int(done_data.get("ctrl_bytes", 0))}
            self.progress("done", result)
            return result
        finally:
            for child in self.children:
                child.close()
            if self.server_connection:
                self.server_connection.close()
            if self.listener:
                self.listener.close()

    def _prepare_file(self) -> None:
        self.size = self.path.stat().st_size
        digest = hashlib.sha256()
        with self.path.open("rb") as source:
            while block := source.read(1024 * 1024):
                digest.update(block)
        self.digest = digest.hexdigest()
        self.total = (self.size + CHUNK_SIZE - 1) // CHUNK_SIZE

    def _open_listener(self) -> None:
        self.listener = open_listener(self.listen_port, self.receiver_count)
        self.listen_port = self.listener.getsockname()[1]

    def _expect_hello(self) -> None:
        assert self.server_connection is not None
        message, data = self.server_connection.receive_json(first_timeout=10)
        if message.message_type == MessageType.ERROR:
            self._raise_error(data)
        if message.message_type != MessageType.HELLO:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "expected server HELLO")

    def _measure_rtt(self) -> float:
        assert self.server_connection is not None
        samples = []
        for sequence in range(10):
            started = time.perf_counter()
            self.server_connection.send(MessageType.PING, b"", sequence)
            message = self.server_connection.receive(first_timeout=10)
            if message.message_type != MessageType.PONG or message.sequence != sequence:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "invalid PONG")
            samples.append((time.perf_counter() - started) * 1000)
        return sum(samples) / len(samples)

    def _accept_children(self, count: int) -> None:
        assert self.listener is not None
        self.listener.settimeout(600)
        matched_names: set[str] = set()
        for _ in range(count):
            sock, address = self.listener.accept()
            child = Connection(sock, f"child {address[0]}:{address[1]}")
            message, data = child.receive_json(first_timeout=30)
            if message.message_type != MessageType.HELLO or data.get("role") != "data-receiver":
                child.close()
                raise DSNPError(ErrorCode.BAD_MESSAGE, "child data handshake failed")
            peer_name = str(data.get("name", ""))
            listen_port = data.get("listen_port")
            peer = None
            if peer_name:
                peer = next((p for p in self.peers if p.get("role") == "receiver" and p.get("name") == peer_name and str(p["name"]) not in matched_names), None)
            if peer is None:
                peer = next((p for p in self.peers if p.get("role") == "receiver" and p.get("ip") == address[0] and p.get("port") == listen_port and str(p["name"]) not in matched_names), None)
            if peer is None:
                peer = next((p for p in self.peers if p.get("role") == "receiver" and str(p["name"]) not in matched_names), None)
            if peer is not None:
                matched_names.add(str(peer["name"]))
            if self.mode == "p2p" and peer is not None and "chunk_start" in peer and "chunk_end" in peer:
                chunk_start = int(peer["chunk_start"])
                chunk_end = int(peer["chunk_end"])
            else:
                chunk_start = 0
                chunk_end = self.total
            child.send_json(
                MessageType.ACCEPT,
                {
                    "name": self.path.name,
                    "size": self.size,
                    "sha256": self.digest,
                    "ack_every": self.ack_every,
                    "total": self.total,
                    "chunk_start": chunk_start,
                    "chunk_end": chunk_end,
                },
            )
            info = {
                "index": len(self.children),
                "name": str(peer["name"]) if peer is not None else peer_name or f"R{len(self.children) + 1}",
                "ip": address[0],
                "port": address[1],
                "listen_port": listen_port,
                "chunk_start": chunk_start,
                "chunk_end": chunk_end,
            }
            self.children.append(child)
            self.child_info.append(info)
            self.progress("child_connected", info)

    def kill(self) -> None:
        """Abort the transfer by closing every socket (used by the browser Stop button)."""
        self.abort.set()
        for connection in [*self.children, self.server_connection]:
            if connection:
                connection.close()
        if self.listener:
            self.listener.close()

    def _stream_child(self, child: Connection, child_index: int, chunk_start: int, chunk_end: int, errors: list[BaseException]) -> None:
        try:
            slice_total = max(0, chunk_end - chunk_start)
            bytes_acked = 0
            with self.path.open("rb") as source:
                source.seek(chunk_start * CHUNK_SIZE)
                sequence = chunk_start
                while sequence < chunk_end and not self.abort.is_set():
                    window: list[tuple[int, bytes]] = []
                    for _ in range(min(self.ack_every, chunk_end - sequence)):
                        chunk = source.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        window.append((sequence, chunk))
                        sequence += 1
                    if not window:
                        break
                    for seq, chunk in window:
                        child.send(MessageType.DATA, chunk, seq)
                    last = window[-1][0]
                    retries = 0
                    while True:
                        try:
                            acknowledgement = child.receive(first_timeout=self.ack_timeout)
                        except DSNPError as exc:
                            if exc.code != ErrorCode.TIMEOUT or retries >= MAX_RETRIES:
                                raise
                            retries += 1
                            self.progress("retransmit", {"index": child_index, "from": window[0][0], "to": last, "attempt": retries})
                            for retry_sequence, retry_chunk in window:
                                child.send(MessageType.DATA, retry_chunk, retry_sequence)
                            continue
                        if acknowledgement.message_type == MessageType.ACK and acknowledgement.sequence >= last:
                            break
                        if acknowledgement.message_type == MessageType.ERROR:
                            self._raise_error(json_payload(acknowledgement))
                        if retries >= MAX_RETRIES:
                            raise DSNPError(ErrorCode.TIMEOUT, "ACK retries exhausted")
                        retries += 1
                        self.progress("retransmit", {"index": child_index, "from": window[0][0], "to": last, "attempt": retries})
                        for seq, chunk in window:
                            child.send(MessageType.DATA, chunk, seq)
                    bytes_acked += sum(len(chunk) for _, chunk in window)
                    self.progress(
                        "child_progress",
                        {
                            "index": child_index,
                            "acked": last - chunk_start + 1,
                            "total": slice_total,
                            "chunk_start": chunk_start,
                            "chunk_end": chunk_end,
                            "last_seq": last,
                            "bytes": bytes_acked,
                        },
                    )
                if self.abort.is_set():
                    # Another child failed: tell this receiver explicitly instead of faking completion.
                    child.send_json(MessageType.ERROR, {"code": int(ErrorCode.PEER_DISCONNECTED), "text": "transfer aborted: another receiver failed"})
                    return
                child.send_json(MessageType.DONE, {"chunks": slice_total})
                confirmation, _ = child.receive_json(first_timeout=30)
                if confirmation.message_type != MessageType.DONE:
                    raise DSNPError(ErrorCode.PEER_DISCONNECTED, "child did not confirm completion")
                self.progress("child_done", child_index)
        except BaseException as exc:
            self.abort.set()
            if isinstance(exc, OSError) and not isinstance(exc, DSNPError):  # ConnectionError etc.
                exc = DSNPError(ErrorCode.PEER_DISCONNECTED, f"receiver {child_index + 1} lost: {exc}")
            self.progress("child_error", {"index": child_index, "error": str(exc)})
            errors.append(exc)

    def _send_server_error(self, error: BaseException) -> None:
        if self.server_connection is not None:
            code = error.code if isinstance(error, DSNPError) else ErrorCode.PEER_DISCONNECTED
            try:
                self.server_connection.send_json(MessageType.ERROR, {"code": int(code), "text": str(error)})
            except OSError:
                pass

    @staticmethod
    def _raise_error(data: dict[str, object]) -> None:
        try:
            code = ErrorCode(int(data["code"]))
        except (KeyError, TypeError, ValueError):
            code = ErrorCode.BAD_MESSAGE
        raise DSNPError(code, str(data.get("text", "remote error")))


def format_peers(peers: list[dict[str, object]]) -> str:
    """'S=ip:port; R1=ip:port<-S; R2=ip:port<-R1' - who received data from whom."""
    parts = []
    for peer in peers:
        text = f"{peer.get('name')}={peer.get('ip')}:{peer.get('port')}"
        if peer.get("parent"):
            text += f"<-{peer['parent']}"
        parts.append(text)
    return "; ".join(parts)


def main() -> None:
    parser = argparse.ArgumentParser(description="DropShareNow sender")
    parser.add_argument("--server", required=True, help="server IP or hostname")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--file", required=True)
    parser.add_argument("--receivers", type=int, default=1)
    parser.add_argument("--ack-every", type=int, default=1)
    parser.add_argument("--listen-port", type=int, default=0)
    parser.add_argument("--fixed-code")
    parser.add_argument("--mode", choices=("star", "p2p"), default="star")
    parser.add_argument("--results", default="results.csv", help="CSV that gets one row per transfer ('' to disable)")
    args = parser.parse_args()

    def show(name: str, value: object) -> None:
        if name != "child_progress":
            print(name, value)

    node = SenderNode((args.server, args.port), args.file, args.receivers, args.ack_every, args.listen_port, args.fixed_code, progress=show, mode=args.mode)
    result = node.run()
    print(result)
    if args.results:
        from results_log import append_row
        written = append_row(args.results, {**node.summary(), "source": "cli", "status": "PASS"})
        print(f"row saved to {written}")


if __name__ == "__main__":
    main()
