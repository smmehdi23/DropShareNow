"""DropShareNow receiver node."""

from __future__ import annotations

import hashlib
import os
import select
import socket
import threading
import time
import argparse
from pathlib import Path
from typing import Callable

from dsnp import CHUNK_SIZE, MAX_RETRIES, Connection, DSNPError, ErrorCode, MessageType, json_payload, normalise_code, open_listener

Progress = Callable[[str, object], None]


class ReceiverNode:
    def __init__(self, server: tuple[str, int], code: str, output_dir: str | Path = ".", listen_port: int = 0, progress: Progress | None = None, ack_timeout: float = 5.0, measure_rtt: bool = False):
        self.server_address = server
        self.code = code
        self.output_dir = Path(output_dir)
        self.listen_port = listen_port
        self._user_progress = progress or (lambda _name, _value: None)
        self.ack_timeout = ack_timeout
        self.measure_rtt = measure_rtt
        self.rtt_ms: float | None = None
        self.local_ip = ""
        self.topology: dict[str, object] = {}
        self.chunks_received = 0
        self.sha256 = ""
        self.verified: bool | None = None
        self.saved_path = ""
        self.started_at: float | None = None
        self.ended_at: float | None = None
        self.server_connection: Connection | None = None
        self.parent: Connection | None = None
        self.child: Connection | None = None
        self.peer_connections: list[Connection] = []
        self.peer_conn_lock = threading.Lock()
        self.listener: socket.socket | None = None
        self.abort = threading.Event()
        self.partial_path: Path | None = None
        self.info: dict[str, object] = {}
        self.fault_drop_ack_once = False
        self.corrupt_sequence: int | None = None
        self.duplicates = 0
        self.forwarded = 0
        self.forward_retransmits = 0
        self.from_sender = 0
        self.from_peers = 0

    def _register_peer_conn(self, conn: Connection) -> None:
        with self.peer_conn_lock:
            self.peer_connections.append(conn)

    def _report_progress(self, written: int, received: int) -> None:
        self.progress(
            "progress",
            {
                "bytes": written,
                "size": int(self.info.get("size", 0)),
                "chunks": received,
                "total": int(self.info.get("total", 0)),
                "duplicates": self.duplicates,
                "forwarded": self.forwarded,
                "forward_retransmits": self.forward_retransmits,
                "from_sender": self.from_sender,
                "from_peers": self.from_peers,
            },
        )

    def progress(self, name: str, value: object) -> None:
        if name == "local":
            self.local_ip = str(value["ip"])
        elif name == "topology":
            self.topology = dict(value)
        elif name == "parent_connected":
            self.started_at = time.perf_counter()
        elif name == "progress":
            self.chunks_received = int(value["chunks"])
        elif name == "verified":
            self.sha256 = str(value["sha256"])
            self.verified = bool(value["ok"])
        elif name == "done":
            self.ended_at = time.perf_counter()
            self.saved_path = str(value)
        self._user_progress(name, value)

    def summary(self) -> dict[str, object]:
        """Everything known about this transfer, also after a failure (one results.csv row)."""
        from sender import format_peers

        size = int(self.info.get("size", 0) or 0)
        end = self.ended_at or time.perf_counter()
        seconds = end - self.started_at if self.started_at else None
        done = self.ended_at is not None and bool(seconds)
        peers = list(self.topology.get("peers") or [])
        me = str(self.topology.get("self", ""))
        parent = next((p for p in peers if p.get("name") == me), {}).get("parent")
        return {
            "role": "receiver", "code": normalise_code(self.code), "mode": self.info.get("mode", ""),
            "file_name": self.info.get("name", ""), "file_bytes": size or "", "size_mb": round(size / (1024 * 1024), 3) if size else "",
            "sha256": self.sha256 or self.info.get("sha256", ""), "verified": self.verified, "chunk_size": CHUNK_SIZE,
            "chunks_total": self.info.get("total", ""), "chunks_done": self.chunks_received,
            "ack_every": self.info.get("ack_every", ""), "seconds": seconds, "rtt_ms": self.rtt_ms,
            "mbps": size * 8 / seconds / 1_000_000 if done else None, "mb_per_s": size / (1024 * 1024) / seconds if done else None,
            "retransmits": self.forward_retransmits, "duplicates": self.duplicates, "forwarded": self.forwarded,
            "server": f"{self.server_address[0]}:{self.server_address[1]}", "local_ip": self.local_ip, "local_port": self.listen_port,
            "node": me, "parent": f"{parent or '?'}={self.topology.get('parent_ip')}:{self.topology.get('parent_port')}" if self.topology else "",
            "peers": format_peers(peers), "saved_path": self.saved_path,
        }

    def run(self) -> Path:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self._open_listener()
        try:
            self.server_connection = Connection.connect(self.server_address)
            self.progress("local", {"ip": self.server_connection.sock.getsockname()[0], "port": self.listen_port})
            self.server_connection.send_json(MessageType.HELLO, {"role": "receiver"})
            self._expect_hello()
            self.server_connection.send_json(MessageType.JOIN, {"code": self.code, "listen_port": self.listen_port})
            message, data = self.server_connection.receive_json(first_timeout=30)
            if message.message_type == MessageType.ERROR:
                self._raise_error(data)
            if message.message_type != MessageType.ACCEPT:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "expected ACCEPT")
            self.info = data
            self.progress("info", data)
            early = self._measure_rtt() if self.measure_rtt else None
            if early is not None:
                message, topology = early, json_payload(early)
            else:
                message, topology = self.server_connection.receive_json(first_timeout=600)
            if message.message_type == MessageType.ERROR:
                self._raise_error(topology)
            if message.message_type != MessageType.PEER_LIST:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "expected PEER_LIST")
            self.progress("topology", topology)
            self.parent = Connection.connect((str(topology["parent_ip"]), int(topology["parent_port"])))
            self.parent.send_json(MessageType.HELLO, {"role": "data-receiver", "listen_port": self.listen_port, "name": str(topology.get("self", ""))})
            direct_message, direct_info = self.parent.receive_json(first_timeout=30)
            if direct_message.message_type != MessageType.ACCEPT:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "parent rejected data connection")
            self.progress("parent_connected", {"ip": str(topology["parent_ip"]), "port": int(topology["parent_port"])})
            if str(self.info.get("mode", "star")) == "p2p":
                result = self._receive_p2p_swarm(topology, direct_info)
            else:
                result = self._receive_file(direct_info)
            self.server_connection.send_json(MessageType.DONE, {"ok": True, "bytes": self.info["size"]})
            self.progress("done", result)
            return result
        except BaseException as exc:
            self._report_error(exc)
            self._delete_partial()
            raise
        finally:
            self.close()

    def _measure_rtt(self, probes: int = 5):
        """PING the server while waiting for PEER_LIST; returns PEER_LIST/ERROR if it arrived meanwhile."""
        assert self.server_connection is not None
        samples = []
        early = None
        for sequence in range(probes):
            started = time.perf_counter()
            self.server_connection.send(MessageType.PING, b"", sequence)
            while True:
                message = self.server_connection.receive(first_timeout=10)
                if message.message_type == MessageType.PONG and message.sequence == sequence:
                    samples.append((time.perf_counter() - started) * 1000)
                    break
                if message.message_type == MessageType.ERROR:
                    return message
                if message.message_type == MessageType.PEER_LIST:
                    early = message
                elif message.message_type != MessageType.PONG:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "unexpected message while measuring RTT")
        self.rtt_ms = sum(samples) / len(samples)
        self.progress("rtt", self.rtt_ms)
        return early

    def kill(self) -> None:
        """Abruptly close every socket for failure testing."""
        self.abort.set()
        self.close()

    def close(self) -> None:
        with self.peer_conn_lock:
            peers = list(self.peer_connections)
            self.peer_connections.clear()
        for connection in (*peers, self.child, self.parent, self.server_connection):
            if connection:
                connection.close()
        if self.listener:
            try:
                self.listener.close()
            except OSError:
                pass

    def _open_listener(self) -> None:
        self.listener = open_listener(self.listen_port, 64)
        self.listen_port = self.listener.getsockname()[1]

    def _receive_p2p_swarm(self, topology: dict[str, object], direct_info: dict[str, object]) -> Path:
        expected_size = int(self.info["size"])
        expected_digest = str(self.info["sha256"])
        expected_total = int(self.info["total"])
        ack_every = int(self.info.get("ack_every", 1))
        self_name = str(topology.get("self", "R1"))
        my_start = int(direct_info.get("chunk_start", topology.get("chunk_start", 0)))
        my_end = int(direct_info.get("chunk_end", topology.get("chunk_end", expected_total)))
        other_peers = [p for p in (topology.get("peers") or []) if p.get("role") == "receiver" and p.get("name") != self_name]
        expected_upload_peers = len(other_peers) if my_end > my_start else 0

        name = Path(str(self.info["name"])).name or "received.bin"
        final_path = self._unique_path(name)
        self.partial_path = final_path.with_name(final_path.name + ".part")

        file_lock = threading.Lock()
        state_lock = threading.Lock()
        chunk_cond = threading.Condition(state_lock)
        have_chunks: set[int] = set()
        written_bytes = [0]
        errors: list[BaseException] = []
        transfer_done = threading.Event()

        def record_error(exc: BaseException) -> None:
            with state_lock:
                if not errors:
                    errors.append(exc)
                self.abort.set()
                chunk_cond.notify_all()
            with self.peer_conn_lock:
                for conn in list(self.peer_connections):
                    conn.close()
            if self.listener:
                try:
                    self.listener.close()
                except OSError:
                    pass

        def watch_server() -> None:
            assert self.server_connection is not None
            while not transfer_done.is_set() and not self.abort.is_set():
                try:
                    readable, _, _ = select.select([self.server_connection.sock], [], [], 0.15)
                except OSError:
                    break
                if not readable:
                    continue
                try:
                    msg = self.server_connection.receive(first_timeout=2.0)
                    if msg.message_type == MessageType.ERROR:
                        self._raise_error(json_payload(msg))
                except BaseException as exc:
                    record_error(exc)
                    return

        def write_chunk(seq: int, payload: bytes, source_name: str, dest) -> None:
            with file_lock:
                dest.seek(seq * CHUNK_SIZE)
                dest.write(payload)
            with state_lock:
                if seq not in have_chunks:
                    have_chunks.add(seq)
                    written_bytes[0] += len(payload)
                    if source_name == "S":
                        self.from_sender += 1
                    else:
                        self.from_peers += 1
                    total_have = len(have_chunks)
                    total_bytes = written_bytes[0]
                    chunk_cond.notify_all()
                else:
                    return
            self.progress("chunk", {"seq": seq, "source": source_name})
            self._report_progress(total_bytes, total_have)

        def receive_slice(conn: Connection, source_name: str, start: int, end: int, dest, is_sender: bool = False) -> None:
            expected_seq = start
            slice_count = 0
            slice_total = max(0, end - start)
            if not is_sender:
                self.progress("p2p_link", {"from": source_name, "to": self_name, "direction": "download", "chunk_start": start, "chunk_end": end, "chunks": 0, "total": slice_total, "state": "receiving"})
            while expected_seq < end:
                if self.abort.is_set():
                    raise DSNPError(ErrorCode.PEER_DISCONNECTED, "receiver aborted")
                message = conn.receive(first_timeout=self.ack_timeout * (MAX_RETRIES + 2))
                if message.message_type == MessageType.ERROR:
                    self._raise_error(json_payload(message))
                if message.message_type != MessageType.DATA:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "expected DATA")
                if message.sequence < expected_seq:
                    with state_lock:
                        self.duplicates += 1
                    conn.send(MessageType.ACK, b"", expected_seq - 1)
                    continue
                if message.sequence != expected_seq:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, f"out-of-order DATA (got {message.sequence}, expected {expected_seq})")
                payload = message.payload
                if is_sender and self.corrupt_sequence == expected_seq:
                    payload = bytes([payload[0] ^ 255]) + payload[1:]
                    self.corrupt_sequence = None
                write_chunk(expected_seq, payload, source_name, dest)
                expected_seq += 1
                slice_count += 1
                if is_sender and self.fault_drop_ack_once:
                    self.fault_drop_ack_once = False
                elif slice_count % ack_every == 0 or expected_seq == end:
                    conn.send(MessageType.ACK, b"", expected_seq - 1)
                if not is_sender:
                    self.progress("p2p_link", {"from": source_name, "to": self_name, "direction": "download", "chunk_start": start, "chunk_end": end, "chunks": slice_count, "total": slice_total, "state": "receiving"})
            while True:
                done = conn.receive(first_timeout=30.0)
                if done.message_type == MessageType.DATA and done.sequence < expected_seq:
                    with state_lock:
                        self.duplicates += 1
                    conn.send(MessageType.ACK, b"", expected_seq - 1)
                    continue
                if done.message_type == MessageType.ERROR:
                    self._raise_error(json_payload(done))
                if done.message_type != MessageType.DONE:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "expected DONE")
                break
            conn.send_json(MessageType.DONE, {"ok": True, "chunks": slice_total})
            if not is_sender:
                self.progress("p2p_link", {"from": source_name, "to": self_name, "direction": "download", "chunk_start": start, "chunk_end": end, "chunks": slice_total, "total": slice_total, "state": "done"})

        def serve_peer_slice(conn: Connection, dest) -> None:
            peer_name = "?"
            try:
                msg, data = conn.receive_json(first_timeout=30)
                if msg.message_type != MessageType.HELLO or data.get("role") != "peer-receiver":
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "peer handshake failed")
                peer_name = str(data.get("name", "?"))
                slice_total = max(0, my_end - my_start)
                conn.send_json(MessageType.ACCEPT, {"name": self.info["name"], "chunk_start": my_start, "chunk_end": my_end, "ack_every": ack_every})
                self.progress("p2p_link", {"from": self_name, "to": peer_name, "direction": "upload", "chunk_start": my_start, "chunk_end": my_end, "chunks": 0, "total": slice_total, "state": "sharing"})
                seq = my_start
                sent_count = 0
                while seq < my_end and not self.abort.is_set():
                    window: list[tuple[int, bytes]] = []
                    for _ in range(min(ack_every, my_end - seq)):
                        with chunk_cond:
                            while seq not in have_chunks and not self.abort.is_set():
                                chunk_cond.wait(timeout=0.25)
                        if self.abort.is_set():
                            return
                        with file_lock:
                            dest.seek(seq * CHUNK_SIZE)
                            chunk_len = min(CHUNK_SIZE, expected_size - seq * CHUNK_SIZE)
                            payload = dest.read(chunk_len)
                        window.append((seq, payload))
                        seq += 1
                    for w_seq, w_payload in window:
                        conn.send(MessageType.DATA, w_payload, w_seq)
                    last = window[-1][0]
                    retries = 0
                    while True:
                        try:
                            ack = conn.receive(first_timeout=self.ack_timeout)
                        except DSNPError as exc:
                            if exc.code != ErrorCode.TIMEOUT or retries >= MAX_RETRIES:
                                raise
                            retries += 1
                            with state_lock:
                                self.forward_retransmits += 1
                            for w_seq, w_payload in window:
                                conn.send(MessageType.DATA, w_payload, w_seq)
                            continue
                        if ack.message_type == MessageType.ACK and ack.sequence >= last:
                            break
                        if ack.message_type == MessageType.ERROR:
                            self._raise_error(json_payload(ack))
                        if retries >= MAX_RETRIES:
                            raise DSNPError(ErrorCode.TIMEOUT, f"peer {peer_name} ACK retries exhausted")
                        retries += 1
                        with state_lock:
                            self.forward_retransmits += 1
                        for w_seq, w_payload in window:
                            conn.send(MessageType.DATA, w_payload, w_seq)
                    sent_count += len(window)
                    with state_lock:
                        self.forwarded += len(window)
                        total_have = len(have_chunks)
                        total_bytes = written_bytes[0]
                    self.progress("p2p_link", {"from": self_name, "to": peer_name, "direction": "upload", "chunk_start": my_start, "chunk_end": my_end, "chunks": sent_count, "total": slice_total, "state": "sharing"})
                    self._report_progress(total_bytes, total_have)
                if self.abort.is_set():
                    try:
                        conn.send_json(MessageType.ERROR, {"code": int(ErrorCode.PEER_DISCONNECTED), "text": "peer aborted"})
                    except OSError:
                        pass
                    return
                conn.send_json(MessageType.DONE, {"chunks": slice_total})
                confirmation, _ = conn.receive_json(first_timeout=30)
                if confirmation.message_type != MessageType.DONE:
                    raise DSNPError(ErrorCode.PEER_DISCONNECTED, f"peer {peer_name} did not confirm DONE")
                self.progress("p2p_link", {"from": self_name, "to": peer_name, "direction": "upload", "chunk_start": my_start, "chunk_end": my_end, "chunks": slice_total, "total": slice_total, "state": "done"})
            except BaseException as exc:
                if isinstance(exc, OSError) and not isinstance(exc, DSNPError):
                    exc = DSNPError(ErrorCode.PEER_DISCONNECTED, f"peer {peer_name} lost while uploading: {exc}")
                record_error(exc)
            finally:
                conn.close()

        def accept_peer_uploads(dest) -> None:
            assert self.listener is not None
            self.listener.settimeout(0.5)
            workers: list[threading.Thread] = []
            deadline = time.time() + 300.0
            accepted = 0
            while accepted < expected_upload_peers and not self.abort.is_set():
                if time.time() > deadline:
                    record_error(DSNPError(ErrorCode.TIMEOUT, "timed out waiting for peer connections"))
                    break
                try:
                    sock, address = self.listener.accept()
                except socket.timeout:
                    continue
                except OSError as exc:
                    if not self.abort.is_set():
                        record_error(DSNPError(ErrorCode.PEER_DISCONNECTED, f"peer listener error: {exc}"))
                    break
                conn = Connection(sock, f"peer-up {address[0]}:{address[1]}")
                self._register_peer_conn(conn)
                worker = threading.Thread(target=serve_peer_slice, args=(conn, dest), daemon=True)
                worker.start()
                workers.append(worker)
                accepted += 1
            for worker in workers:
                worker.join()

        def download_from_peer(peer: dict[str, object], dest) -> None:
            peer_name = str(peer["name"])
            peer_ip = str(peer["ip"])
            peer_port = int(peer["port"])
            p_start = int(peer.get("chunk_start", 0))
            p_end = int(peer.get("chunk_end", 0))
            if p_end <= p_start:
                return
            conn: Connection | None = None
            try:
                deadline = time.time() + 15.0
                while not self.abort.is_set():
                    try:
                        conn = Connection.connect((peer_ip, peer_port), timeout=5.0)
                        break
                    except OSError:
                        if time.time() >= deadline:
                            raise
                        time.sleep(0.1)
                if conn is None or self.abort.is_set():
                    return
                self._register_peer_conn(conn)
                conn.send_json(MessageType.HELLO, {"role": "peer-receiver", "name": self_name, "listen_port": self.listen_port})
                acc_msg, _ = conn.receive_json(first_timeout=30)
                if acc_msg.message_type == MessageType.ERROR:
                    self._raise_error(json_payload(acc_msg))
                if acc_msg.message_type != MessageType.ACCEPT:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, f"peer {peer_name} rejected connection")
                receive_slice(conn, peer_name, p_start, p_end, dest, is_sender=False)
            except BaseException as exc:
                if isinstance(exc, OSError) and not isinstance(exc, DSNPError):
                    exc = DSNPError(ErrorCode.PEER_DISCONNECTED, f"peer {peer_name} lost while downloading: {exc}")
                record_error(exc)
            finally:
                if conn is not None:
                    conn.close()

        assert self.parent is not None
        with self.partial_path.open("w+b") as dest:
            watcher = threading.Thread(target=watch_server, daemon=True)
            watcher.start()

            upload_thread: threading.Thread | None = None
            if expected_upload_peers > 0:
                upload_thread = threading.Thread(target=accept_peer_uploads, args=(dest,), daemon=True)
                upload_thread.start()

            download_threads = [
                threading.Thread(target=download_from_peer, args=(peer, dest), daemon=True)
                for peer in other_peers
                if int(peer.get("chunk_end", 0)) > int(peer.get("chunk_start", 0))
            ]
            for thread in download_threads:
                thread.start()

            try:
                receive_slice(self.parent, "S", my_start, my_end, dest, is_sender=True)
                self.progress("slice_done", {"chunk_start": my_start, "chunk_end": my_end, "from_sender": max(0, my_end - my_start)})
            except BaseException as exc:
                if isinstance(exc, OSError) and not isinstance(exc, DSNPError):
                    exc = DSNPError(ErrorCode.PEER_DISCONNECTED, f"sender link lost: {exc}")
                record_error(exc)
            finally:
                self.parent.close()

            for thread in download_threads:
                thread.join()
            if upload_thread is not None:
                upload_thread.join()

            transfer_done.set()
            watcher.join(timeout=2.0)

        if errors:
            raise errors[0]
        if self.abort.is_set():
            raise DSNPError(ErrorCode.PEER_DISCONNECTED, "receiver aborted")

        digest = hashlib.sha256()
        actual_size = 0
        with self.partial_path.open("rb") as verify_file:
            while block := verify_file.read(1024 * 1024):
                digest.update(block)
                actual_size += len(block)
        actual_digest = digest.hexdigest()
        if actual_size != expected_size or actual_digest != expected_digest:
            self._delete_partial()
            self.progress("verified", {"ok": False, "sha256": actual_digest, "expected": expected_digest})
            raise DSNPError(ErrorCode.CHECKSUM_MISMATCH, "size or SHA-256 mismatch")
        self.progress("verified", {"ok": True, "sha256": actual_digest, "expected": expected_digest})
        os.replace(self.partial_path, final_path)
        self.partial_path = None
        return final_path

    def _expect_hello(self) -> None:
        assert self.server_connection is not None
        message, data = self.server_connection.receive_json(first_timeout=10)
        if message.message_type == MessageType.ERROR:
            self._raise_error(data)
        if message.message_type != MessageType.HELLO:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "expected server HELLO")

    def _receive_file(self, direct_info: dict[str, object]) -> Path:
        expected_size = int(self.info["size"])
        expected_digest = str(self.info["sha256"])
        expected_total = int(self.info["total"])
        ack_every = int(self.info.get("ack_every", 1))
        name = Path(str(self.info["name"])).name or "received.bin"
        final_path = self._unique_path(name)
        self.partial_path = final_path.with_name(final_path.name + ".part")
        digest = hashlib.sha256()
        received = 0
        written = 0
        assert self.parent is not None
        with self.partial_path.open("wb") as destination:
            while received < expected_total:
                if self.abort.is_set():
                    raise DSNPError(ErrorCode.PEER_DISCONNECTED, "receiver aborted")
                # Wait longer than the sender's full retry budget; otherwise both
                # sides time out at the same instant when an ACK is lost.
                message = self.parent.receive(first_timeout=self.ack_timeout * (MAX_RETRIES + 2))
                if message.message_type == MessageType.ERROR:
                    self._raise_error(json_payload(message))
                if message.message_type != MessageType.DATA:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "expected DATA")
                if message.sequence < received:
                    self.duplicates += 1
                    self.parent.send(MessageType.ACK, b"", received - 1)
                    continue
                if message.sequence != received:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "out-of-order DATA")
                if self.corrupt_sequence == received:
                    message = type(message)(message.message_type, message.sequence, bytes([message.payload[0] ^ 255]) + message.payload[1:])
                    self.corrupt_sequence = None
                destination.write(message.payload)
                destination.flush()
                digest.update(message.payload)
                written += len(message.payload)
                received += 1
                if self.fault_drop_ack_once:
                    self.fault_drop_ack_once = False
                elif received % ack_every == 0 or received == expected_total:
                    self.parent.send(MessageType.ACK, b"", received - 1)
                self._report_progress(written, received)
            while True:
                done = self.parent.receive(first_timeout=30.0)
                if done.message_type == MessageType.DATA and done.sequence < received:
                    self.duplicates += 1
                    self.parent.send(MessageType.ACK, b"", received - 1)
                    continue
                if done.message_type != MessageType.DONE:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "expected parent DONE")
                break
        actual_digest = digest.hexdigest()
        if written != expected_size or actual_digest != expected_digest:
            self._delete_partial()
            self.progress("verified", {"ok": False, "sha256": actual_digest, "expected": expected_digest})
            raise DSNPError(ErrorCode.CHECKSUM_MISMATCH, "size or SHA-256 mismatch")
        self.progress("verified", {"ok": True, "sha256": actual_digest, "expected": expected_digest})
        os.replace(self.partial_path, final_path)
        self.partial_path = None
        self.parent.send_json(MessageType.DONE, {"ok": True, "bytes": written})
        return final_path

    def _unique_path(self, name: str) -> Path:
        candidate = self.output_dir / name
        stem, suffix = candidate.stem, candidate.suffix
        index = 1
        while candidate.exists() or candidate.with_name(candidate.name + ".part").exists():
            candidate = self.output_dir / f"{stem} ({index}){suffix}"
            index += 1
        return candidate

    def _delete_partial(self) -> None:
        if self.partial_path:
            try:
                self.partial_path.unlink(missing_ok=True)
            except OSError:
                pass
            self.partial_path = None

    def _report_error(self, error: BaseException) -> None:
        if self.server_connection is None:
            return
        code = error.code if isinstance(error, DSNPError) else ErrorCode.PEER_DISCONNECTED
        try:
            self.server_connection.send_json(MessageType.ERROR, {"code": int(code), "text": str(error)})
        except (OSError, DSNPError):
            pass

    @staticmethod
    def _raise_error(data: dict[str, object]) -> None:
        try:
            code = ErrorCode(int(data["code"]))
        except (KeyError, TypeError, ValueError):
            code = ErrorCode.BAD_MESSAGE
        raise DSNPError(code, str(data.get("text", "remote error")))


def main() -> None:
    parser = argparse.ArgumentParser(description="DropShareNow receiver")
    parser.add_argument("--server", required=True, help="server IP or hostname")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--code", required=True)
    parser.add_argument("--out", default="received")
    parser.add_argument("--listen-port", type=int, default=0)
    parser.add_argument("--daemon", action="store_true", help="repeat joins for benchmark runs")
    parser.add_argument("--retry-seconds", type=float, default=0.3)
    parser.add_argument("--results", default="results.csv", help="CSV that gets one row per transfer ('' to disable)")
    args = parser.parse_args()
    source = "bench" if args.daemon else "cli"
    while True:
        node = ReceiverNode((args.server, args.port), args.code, args.out, args.listen_port)
        try:
            result = node.run()
            print(f"received {result}")
            save_row(args.results, node, source)
            if not args.daemon:
                break
            Path(result).unlink(missing_ok=True)
        except Exception as exc:
            print(f"receiver attempt failed (not saved to results): {exc}")
            if not args.daemon:
                raise
            time.sleep(args.retry_seconds)


def save_row(path: str, node: ReceiverNode, source: str) -> None:
    if not path:
        return
    from results_log import append_row
    written = append_row(path, {**node.summary(), "source": source, "status": "PASS"})
    print(f"row saved to {written}")


if __name__ == "__main__":
    main()
