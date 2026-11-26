"""DropShareNow Protocol v1.

The module contains only protocol mechanics. It deliberately does not know
about files, sessions, or the GUI.
"""

from __future__ import annotations

import json
import select
import socket
import struct
import threading
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

VERSION = 1
HEADER = struct.Struct("!BBII")
MAX_PAYLOAD = 4 * 1024 * 1024
CHUNK_SIZE = 64 * 1024
ACK_TIMEOUT = 5.0
MAX_RETRIES = 3


class MessageType(IntEnum):
    HELLO = 1
    FILE_OFFER = 2
    CODE = 3
    JOIN = 4
    ACCEPT = 5
    REJECT = 6
    PEER_LIST = 7
    DATA = 8
    ACK = 9
    DONE = 10
    ERROR = 11
    START = 12
    PING = 13
    PONG = 14


class ErrorCode(IntEnum):
    BAD_MESSAGE = 1
    INVALID_CODE = 2
    EXPIRED_CODE = 3
    SESSION_FULL = 4
    CHECKSUM_MISMATCH = 5
    TIMEOUT = 6
    PEER_DISCONNECTED = 7


class DSNPError(Exception):
    def __init__(self, code: ErrorCode, text: str):
        super().__init__(f"DSNP {code.name} ({int(code)}): {text}")
        self.code = code
        self.text = text


@dataclass(frozen=True)
class Message:
    message_type: MessageType
    sequence: int
    payload: bytes


class Connection:
    """A framed DSNP connection with serialized writes."""

    def __init__(self, sock: socket.socket, name: str = "peer"):
        self.sock = sock
        self.name = name
        self.send_lock = threading.Lock()
        self.bytes_sent = 0
        self.bytes_received = 0
        self.closed = False
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass  # non-TCP socket (e.g. socketpair in unit tests)

    @classmethod
    def connect(cls, address: tuple[str, int], timeout: float = 10.0) -> "Connection":
        sock = socket.create_connection(address, timeout=timeout)
        sock.setblocking(True)
        return cls(sock, f"{address[0]}:{address[1]}")

    def send(self, message_type: MessageType, payload: bytes = b"", sequence: int = 0) -> None:
        if len(payload) > MAX_PAYLOAD:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "payload exceeds 4 MiB")
        packet = HEADER.pack(VERSION, int(message_type), sequence, len(payload)) + payload
        with self.send_lock:
            self.sock.sendall(packet)
            self.bytes_sent += len(packet)

    def send_json(self, message_type: MessageType, value: dict[str, Any], sequence: int = 0) -> None:
        payload = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self.send(message_type, payload, sequence)

    def receive(self, first_timeout: float | None = None, stall_timeout: float = 30.0) -> Message:
        header = self._recv_exact(HEADER.size, first_timeout, stall_timeout)
        version, raw_type, sequence, payload_length = HEADER.unpack(header)
        if version != VERSION or payload_length > MAX_PAYLOAD:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "invalid header")
        try:
            message_type = MessageType(raw_type)
        except ValueError as exc:
            raise DSNPError(ErrorCode.BAD_MESSAGE, f"unknown message type {raw_type}") from exc
        payload = self._recv_exact(payload_length, None, stall_timeout)
        return Message(message_type, sequence, payload)

    def receive_json(self, first_timeout: float | None = None) -> tuple[Message, dict[str, Any]]:
        message = self.receive(first_timeout=first_timeout)
        try:
            value = json.loads(message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "payload is not JSON") from exc
        if not isinstance(value, dict):
            raise DSNPError(ErrorCode.BAD_MESSAGE, "JSON payload must be an object")
        return message, value

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.sock.close()

    def _recv_exact(self, length: int, first_timeout: float | None, stall_timeout: float) -> bytes:
        chunks: list[bytes] = []
        remaining = length
        first = True
        while remaining:
            timeout = first_timeout if first else stall_timeout
            if timeout is not None:
                readable, _, _ = select.select([self.sock], [], [], timeout)
                if not readable:
                    raise DSNPError(ErrorCode.TIMEOUT, "no new message arrived before timeout")
            chunk = self.sock.recv(remaining)
            if not chunk:
                raise ConnectionError(f"{self.name} closed the connection")
            self.bytes_received += len(chunk)
            chunks.append(chunk)
            remaining -= len(chunk)
            first = False
        return b"".join(chunks)


def exclusive_bind(sock: socket.socket) -> None:
    """Make a second program on the same port fail instead of silently sharing it.

    On Windows SO_REUSEADDR lets two processes listen on one port, so a stale
    server/api/sender would steal connections; SO_EXCLUSIVEADDRUSE forbids that.
    """
    if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    else:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)


def open_listener(port: int, backlog: int, host: str = "0.0.0.0") -> socket.socket:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    exclusive_bind(listener)
    try:
        listener.bind((host, port))
    except OSError as exc:
        listener.close()
        raise OSError(exc.errno, f"port {port} is already in use on this laptop (another DropShare program is using it): {exc.strerror}") from exc
    listener.listen(backlog)
    return listener


def json_payload(message: Message) -> dict[str, Any]:
    try:
        value = json.loads(message.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DSNPError(ErrorCode.BAD_MESSAGE, "payload is not JSON") from exc
    if not isinstance(value, dict):
        raise DSNPError(ErrorCode.BAD_MESSAGE, "JSON payload must be an object")
    return value


def normalise_code(value: str) -> str:
    return "".join(value.upper().split()).replace("-", "")


def chunk_slices(total: int, count: int) -> list[tuple[int, int]]:
    """Partition `total` chunks evenly across `count` receivers as [start, end) ranges."""
    if count <= 0:
        return []
    base, extra = divmod(max(0, total), count)
    ranges: list[tuple[int, int]] = []
    offset = 0
    for index in range(count):
        length = base + (1 if index < extra else 0)
        ranges.append((offset, offset + length))
        offset += length
    return ranges
