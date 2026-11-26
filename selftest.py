"""Local integration checks for DropShareNow.

These tests exercise real TCP sockets and threads, but localhost is not a
replacement for the required three-host demonstration.
"""

from __future__ import annotations

import hashlib
import tempfile
import threading
import time
from pathlib import Path

from receiver import ReceiverNode
from sender import SenderNode
from server import RendezvousServer
from dsnp import Connection, ErrorCode, MessageType, DSNPError


class CaseFailure(Exception):
    pass


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as source:
        while block := source.read(1024 * 1024):
            value.update(block)
    return value.hexdigest()


def transfer(receiver_count: int, ack_every: int = 1, fault: str | None = None, mode: str = "star", file_bytes: int = 2 * 1024 * 1024 + 123) -> None:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        source = root / "source.bin"
        source.write_bytes(bytes((index * 37) % 256 for index in range(file_bytes)))
        output_dirs = [root / f"receiver-{index}" for index in range(receiver_count)]
        server = RendezvousServer("127.0.0.1", 0, ttl=20, allow_fixed_codes=True)
        server.start()
        code_ready = threading.Event()
        failures: list[BaseException] = []
        sender_result: list[dict[str, object]] = []
        receivers: list[ReceiverNode] = []

        def sender_progress(name: str, value: object) -> None:
            if name == "code":
                code_ready.set()
                sender_progress.code = str(value)

        sender_progress.code = ""

        def run_sender() -> None:
            try:
                sender_result.append(SenderNode(("127.0.0.1", server.port), source, receiver_count, ack_every, fixed_code="TEST01", progress=sender_progress, ack_timeout=1, mode=mode).run())
            except BaseException as exc:
                failures.append(exc)

        sender_thread = threading.Thread(target=run_sender)
        sender_thread.start()
        if not code_ready.wait(5):
            raise CaseFailure("sender did not publish a code")
        for output_dir in output_dirs:
            output_dir.mkdir()
            node = ReceiverNode(("127.0.0.1", server.port), sender_progress.code, output_dir, ack_timeout=1)
            if fault == "drop_ack":
                node.fault_drop_ack_once = True
            if fault == "corrupt" and not receivers:
                node.corrupt_sequence = 0
            receivers.append(node)
            threading.Thread(target=lambda receiver=node: _run_receiver(receiver, failures), daemon=True).start()
        sender_thread.join(30)
        if sender_thread.is_alive():
            raise CaseFailure("sender timed out")
        if fault == "corrupt":
            time.sleep(0.3)
            server.close()
            if not failures:
                raise CaseFailure("expected checksum mismatch error on corrupted chunk")
            if list(root.glob("receiver-*/*.part")):
                raise CaseFailure("partial file was not cleaned up after checksum mismatch")
            return
        deadline = time.time() + 30
        while time.time() < deadline and len(list(root.glob("receiver-*/*.bin"))) < receiver_count:
            time.sleep(0.05)
        if failures:
            raise CaseFailure(str(failures[0]))
        received = [next(output_dir.glob("*.bin"), None) for output_dir in output_dirs]
        if any(path is None or digest(path) != digest(source) for path in received):
            raise CaseFailure(f"checksum mismatch in {mode} transfer")
        if mode == "p2p" and receiver_count > 1 and sender_result and file_bytes >= 65536 and fault is None:
            sent_bytes = int(sender_result[0]["sender_bytes"])
            if sent_bytes > int(file_bytes * 1.15) + 4096:
                raise CaseFailure(f"p2p sender uploaded {sent_bytes} bytes for {file_bytes} B file (expected ~1x)")
            if file_bytes == 512 * 1024 and receiver_count == 4:
                for node in receivers:
                    if node.from_sender != 2 or node.from_peers != 6:
                        raise CaseFailure(f"expected 2 from sender & 6 from peers, got {node.from_sender} & {node.from_peers}")
        server.close()


def _open_sender_session(server: RendezvousServer, receiver_count: int = 1) -> tuple[Connection, str]:
    sender = Connection.connect(("127.0.0.1", server.port))
    sender.send_json(MessageType.HELLO, {"role": "sender"})
    sender.receive_json()
    sender.send_json(MessageType.FILE_OFFER, {"name": "x.bin", "size": 1, "sha256": "0" * 64, "mode": "star", "receivers": receiver_count, "ack_every": 1, "listen_port": 6000})
    message, data = sender.receive_json()
    assert message.message_type is MessageType.CODE
    return sender, str(data["code"])


def _join_and_expect(server: RendezvousServer, code: str, expected: ErrorCode) -> None:
    receiver = Connection.connect(("127.0.0.1", server.port))
    receiver.send_json(MessageType.HELLO, {"role": "receiver"})
    receiver.receive_json()
    receiver.send_json(MessageType.JOIN, {"code": code, "listen_port": 6001})
    message, data = receiver.receive_json(first_timeout=3)
    assert message.message_type is MessageType.ERROR and int(data["code"]) == int(expected)
    receiver.close()


def control_error_cases() -> None:
    server = RendezvousServer("127.0.0.1", 0, ttl=0.2, allow_fixed_codes=True)
    server.start()
    _join_and_expect(server, "WRONG1", ErrorCode.INVALID_CODE)
    sender, code = _open_sender_session(server, 1)
    first = Connection.connect(("127.0.0.1", server.port))
    first.send_json(MessageType.HELLO, {"role": "receiver"})
    first.receive_json()
    first.send_json(MessageType.JOIN, {"code": code, "listen_port": 6001})
    first.receive_json()
    _join_and_expect(server, code, ErrorCode.SESSION_FULL)
    first.close()
    sender.close()
    expired_sender, expired_code = _open_sender_session(server, 1)
    time.sleep(0.6)
    _join_and_expect(server, expired_code, ErrorCode.EXPIRED_CODE)
    expired_sender.close()
    server.close()


def _run_receiver(receiver: ReceiverNode, failures: list[BaseException]) -> None:
    try:
        receiver.run()
    except BaseException as exc:
        failures.append(exc)


def run_case(label: str, function) -> None:
    try:
        function()
        print(f"PASS {label}")
    except BaseException as exc:
        print(f"FAIL {label}: {exc}")


def main() -> None:
    run_case("star mode, 3 receivers", lambda: transfer(3))
    run_case("p2p swarm, 4 receivers, 512 KiB (8 chunks -> 2 each + 6 P2P)", lambda: transfer(4, 1, None, "p2p", 512 * 1024))
    run_case("p2p swarm, 3 receivers, 2 MiB", lambda: transfer(3, 1, None, "p2p"))
    run_case("p2p swarm, 3 receivers, cumulative ACK window 8", lambda: transfer(3, 8, None, "p2p"))
    run_case("p2p swarm, 1 chunk with 3 receivers (total < N)", lambda: transfer(3, 1, None, "p2p", 1024))
    run_case("p2p swarm, dropped ACK is recovered", lambda: transfer(3, 1, "drop_ack", "p2p", 512 * 1024))
    run_case("p2p swarm, corrupted chunk detected and cleaned up", lambda: transfer(3, 1, "corrupt", "p2p", 512 * 1024))
    run_case("star mode, cumulative ACK window 8", lambda: transfer(3, 8))
    run_case("dropped ACK is recovered", lambda: transfer(1, 1, "drop_ack"))
    run_case("control errors: invalid, full, expired", control_error_cases)


if __name__ == "__main__":
    main()
