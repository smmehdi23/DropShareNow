"""DropShareNow rendezvous server.

The server stores session metadata only. File DATA messages travel directly
between the sender and receivers, never through this process.
"""

from __future__ import annotations

import argparse
import logging
import secrets
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

from dsnp import CHUNK_SIZE, Connection, DSNPError, ErrorCode, MessageType, chunk_slices, json_payload, normalise_code, open_listener

CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
DEFAULT_TTL = 300.0


@dataclass
class Participant:
    connection: Connection
    address: tuple[str, int]
    listen_port: int = 0
    role: str = ""
    done: bool = False


@dataclass
class Session:
    code: str
    mode: str
    receiver_count: int
    name: str
    size: int
    sha256: str
    ack_every: int
    sender: Optional[Participant] = None
    receivers: list[Participant] = field(default_factory=list)
    state: str = "waiting"
    created: float = field(default_factory=time.time)
    done_count: int = 0
    sender_done: bool = False
    lock: threading.RLock = field(default_factory=threading.RLock)


class RendezvousServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 5000, ttl: float = DEFAULT_TTL, allow_fixed_codes: bool = False):
        self.host = host
        self.port = port
        self.ttl = ttl
        self.allow_fixed_codes = allow_fixed_codes
        self.sessions: dict[str, Session] = {}
        self.recently_gone: dict[str, float] = {}
        self.lock = threading.RLock()
        self.listener: socket.socket | None = None
        self.stop_event = threading.Event()
        self.log = logging.getLogger("dropshare.server")

    def start(self) -> None:
        self.listener = open_listener(self.port, 100, self.host)
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._cleanup_loop, daemon=True).start()
        threading.Thread(target=self._accept_loop, daemon=True).start()
        self.log.info("rendezvous server listening on %s:%s", self.host, self.port)

    def close(self) -> None:
        self.stop_event.set()
        if self.listener is not None:
            self.listener.close()
        with self.lock:
            sessions = list(self.sessions.values())
            self.sessions.clear()
        for session in sessions:
            self._fail(session, ErrorCode.PEER_DISCONNECTED, "server stopped")

    def _accept_loop(self) -> None:
        assert self.listener is not None
        while not self.stop_event.is_set():
            try:
                sock, address = self.listener.accept()
            except OSError:
                break
            participant = Participant(Connection(sock, f"{address[0]}:{address[1]}"), address)
            threading.Thread(target=self._connection_loop, args=(participant,), daemon=True).start()

    def _connection_loop(self, participant: Participant) -> None:
        session: Session | None = None
        try:
            message, hello = participant.connection.receive_json(first_timeout=10)
            if message.message_type != MessageType.HELLO or hello.get("role") not in {"sender", "receiver"}:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "first message must be HELLO with sender or receiver role")
            participant.role = str(hello["role"])
            participant.connection.send_json(MessageType.HELLO, {"server": "DSNP/1"})
            if participant.role == "sender":
                session = self._sender_handshake(participant)
                self._sender_loop(session)
            else:
                session = self._receiver_handshake(participant)
                self._receiver_loop(session, participant)
        except DSNPError as exc:
            self._send_error(participant.connection, exc.code, exc.text)
        except (ConnectionError, OSError) as exc:
            if session is not None:
                self._participant_lost(session, participant, str(exc))
            else:
                self.log.info("unattached connection ended: %s", exc)
        finally:
            participant.connection.close()

    def _sender_handshake(self, sender: Participant) -> Session:
        while True:
            offer_message = sender.connection.receive(first_timeout=10)
            if offer_message.message_type == MessageType.PING:
                sender.connection.send(MessageType.PONG, offer_message.payload, offer_message.sequence)
                continue
            if offer_message.message_type != MessageType.FILE_OFFER:
                raise DSNPError(ErrorCode.BAD_MESSAGE, "expected FILE_OFFER")
            offer = json_payload(offer_message)
            break
        try:
            mode = str(offer["mode"])
            count = int(offer["receivers"])
            size = int(offer["size"])
            ack_every = int(offer.get("ack_every", 1))
            sender_port = int(offer["listen_port"])
            name = str(offer["name"])
            digest = str(offer["sha256"])
        except (KeyError, TypeError, ValueError) as exc:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "FILE_OFFER fields are invalid") from exc
        if mode not in {"star", "p2p"} or not 1 <= count <= 50 or size < 0 or not 1 <= ack_every <= 64 or not 1 <= sender_port <= 65535:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "FILE_OFFER values are invalid")
        code = normalise_code(str(offer.get("fixed_code", ""))) if self.allow_fixed_codes else ""
        with self.lock:
            if not code:
                code = self._new_code()
            elif code in self.sessions:
                raise DSNPError(ErrorCode.INVALID_CODE, "fixed code is already in use")
            session = Session(code, mode, count, name, size, digest, ack_every)
            sender.listen_port = sender_port
            sender.connection.name = f"sender {sender.address[0]}"
            session.sender = sender
            self.sessions[code] = session
        sender.connection.send_json(MessageType.CODE, {"code": code})
        self.log.info("created code=%s mode=%s receivers=%s", code, mode, count)
        return session

    def _receiver_handshake(self, receiver: Participant) -> Session:
        join_message, join = receiver.connection.receive_json(first_timeout=10)
        if join_message.message_type != MessageType.JOIN:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "expected JOIN")
        code = normalise_code(str(join.get("code", "")))
        try:
            listen_port = int(join["listen_port"])
        except (KeyError, TypeError, ValueError) as exc:
            raise DSNPError(ErrorCode.BAD_MESSAGE, "JOIN listen_port is invalid") from exc
        with self.lock:
            session = self.sessions.get(code)
            if session is None:
                if code in self.recently_gone:
                    raise DSNPError(ErrorCode.EXPIRED_CODE, "code has expired or finished")
                raise DSNPError(ErrorCode.INVALID_CODE, "unknown code")
        with session.lock:
            if session.state != "waiting" or len(session.receivers) >= session.receiver_count:
                raise DSNPError(ErrorCode.SESSION_FULL, "session is full or no longer waiting")
            receiver.listen_port = listen_port
            receiver.connection.name = f"receiver {len(session.receivers) + 1} {receiver.address[0]}"
            session.receivers.append(receiver)
            receiver.connection.send_json(MessageType.ACCEPT, {"name": session.name, "size": session.size, "sha256": session.sha256, "mode": session.mode, "ack_every": session.ack_every, "total": (session.size + CHUNK_SIZE - 1) // CHUNK_SIZE})
            self.log.info("join code=%s receiver=%s/%s", code, len(session.receivers), session.receiver_count)
            if len(session.receivers) == session.receiver_count:
                session.state = "running"
                self._send_topology(session)
        return session

    def _send_topology(self, session: Session) -> None:
        assert session.sender is not None
        # A node that reached us through 127.0.0.1 runs on this host; other hosts must use our LAN address.
        all_participants = [session.sender, *session.receivers]
        lan_ip = next((p.connection.sock.getsockname()[0] for p in all_participants if not p.address[0].startswith("127.")), None)

        def ip_of(participant: Participant) -> str:
            ip = participant.address[0]
            return lan_ip if lan_ip and ip.startswith("127.") else ip

        total_chunks = (session.size + CHUNK_SIZE - 1) // CHUNK_SIZE
        slices = chunk_slices(total_chunks, len(session.receivers)) if session.mode == "p2p" else [(0, total_chunks)] * len(session.receivers)

        peers: list[dict[str, object]] = [{"name": "S", "role": "sender", "ip": ip_of(session.sender), "port": session.sender.listen_port, "parent": None}]
        for index, receiver in enumerate(session.receivers):
            start, end = slices[index]
            entry: dict[str, object] = {
                "name": f"R{index + 1}",
                "role": "receiver",
                "ip": ip_of(receiver),
                "port": receiver.listen_port,
                "parent": "S",
            }
            if session.mode == "p2p":
                entry["chunk_start"] = start
                entry["chunk_end"] = end
                entry["chunk_count"] = end - start
            peers.append(entry)

        sender_ip = ip_of(session.sender)
        sender_port = session.sender.listen_port
        for index, receiver in enumerate(session.receivers):
            start, end = slices[index]
            payload: dict[str, object] = {
                "parent_ip": sender_ip,
                "parent_port": sender_port,
                "children": len(session.receivers) - 1 if session.mode == "p2p" else 0,
                "self": f"R{index + 1}",
                "peers": peers,
            }
            if session.mode == "p2p":
                payload["self_index"] = index
                payload["chunk_start"] = start
                payload["chunk_end"] = end
            receiver.connection.send_json(MessageType.PEER_LIST, payload)

        session.sender.connection.send_json(MessageType.START, {"children": session.receiver_count, "peers": peers})
        self.log.info("started code=%s mode=%s chunks=%s", session.code, session.mode, total_chunks)

    def _sender_loop(self, session: Session) -> None:
        assert session.sender is not None
        try:
            while True:
                message = session.sender.connection.receive(first_timeout=self.ttl)
                if message.message_type == MessageType.PING:
                    session.sender.connection.send(MessageType.PONG, message.payload, message.sequence)
                elif message.message_type == MessageType.DONE:
                    with session.lock:
                        if session.state == "running":
                            session.sender_done = True
                            if session.done_count == session.receiver_count:
                                self._finish(session)
                            else:
                                continue
                    return
                elif message.message_type == MessageType.ERROR:
                    data = json_payload(message)
                    self._fail(session, ErrorCode(int(data.get("code", ErrorCode.BAD_MESSAGE))), str(data.get("text", "sender error")))
                    return
                else:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "unexpected sender message")
        except (ConnectionError, OSError, DSNPError) as exc:
            self._participant_lost(session, session.sender, str(exc))

    def _receiver_loop(self, session: Session, receiver: Participant) -> None:
        try:
            while True:
                message = receiver.connection.receive(first_timeout=self.ttl)
                if message.message_type == MessageType.PING:
                    receiver.connection.send(MessageType.PONG, message.payload, message.sequence)
                elif message.message_type == MessageType.DONE:
                    with session.lock:
                        if not receiver.done:
                            receiver.done = True
                            session.done_count += 1
                        if session.done_count == session.receiver_count and session.sender_done:
                            self._finish(session)
                    return
                elif message.message_type == MessageType.ERROR:
                    data = json_payload(message)
                    self._fail(session, ErrorCode(int(data.get("code", ErrorCode.BAD_MESSAGE))), str(data.get("text", "receiver error")))
                    return
                else:
                    raise DSNPError(ErrorCode.BAD_MESSAGE, "unexpected receiver message")
        except (ConnectionError, OSError, DSNPError) as exc:
            if not receiver.done:
                self._participant_lost(session, receiver, str(exc))

    def _participant_lost(self, session: Session, participant: Participant, text: str) -> None:
        with session.lock:
            if session.state == "finished":
                return
            if session.state == "waiting" and participant.role == "receiver":
                if participant in session.receivers:
                    session.receivers.remove(participant)
                return
        self._fail(session, ErrorCode.PEER_DISCONNECTED, text)

    def _fail(self, session: Session, code: ErrorCode, text: str) -> None:
        with session.lock:
            if session.state == "finished" or session.state == "failed":
                return
            session.state = "failed"
            participants = ([session.sender] if session.sender else []) + list(session.receivers)
            self._remove_session(session)
            for participant in participants:
                if participant is not None:
                    self._send_error(participant.connection, code, text)
                    participant.connection.close()
        self.log.warning("failed code=%s error=%s text=%s", session.code, code.name, text)

    def _send_error(self, connection: Connection, code: ErrorCode, text: str) -> None:
        try:
            connection.send_json(MessageType.ERROR, {"code": int(code), "text": text})
        except (OSError, DSNPError):
            pass

    def _remove_session(self, session: Session) -> None:
        with self.lock:
            self.sessions.pop(session.code, None)
            self.recently_gone[session.code] = time.time()

    def _finish(self, session: Session) -> None:
        session.state = "finished"
        self._remove_session(session)
        if session.sender:
            session.sender.connection.send_json(MessageType.DONE, {"receivers": session.receiver_count, "ctrl_bytes": self._control_bytes(session)})

    def _new_code(self) -> str:
        while True:
            code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(6))
            if code not in self.sessions:
                return code

    def _control_bytes(self, session: Session) -> int:
        participants = ([session.sender] if session.sender else []) + list(session.receivers)
        return sum(p.connection.bytes_sent + p.connection.bytes_received for p in participants if p)

    def _cleanup_loop(self) -> None:
        while not self.stop_event.wait(2.0):
            now = time.time()
            with self.lock:
                expired = [session for session in self.sessions.values() if session.state == "waiting" and now - session.created > self.ttl]
                for session in expired:
                    self._fail(session, ErrorCode.EXPIRED_CODE, "code expired")
                self.recently_gone = {code: timestamp for code, timestamp in self.recently_gone.items() if now - timestamp < self.ttl}


def main() -> None:
    parser = argparse.ArgumentParser(description="DropShareNow DSNP rendezvous server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--ttl", type=float, default=DEFAULT_TTL)
    parser.add_argument("--allow-fixed-codes", action="store_true")
    parser.add_argument("--log", default="dropshare-server.log")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", handlers=[logging.StreamHandler(), logging.FileHandler(args.log)])
    server = RendezvousServer(args.host, args.port, args.ttl, args.allow_fixed_codes)
    try:
        server.start()
    except OSError as exc:
        raise SystemExit(f"Cannot start: {exc}. Is server.py already running in another terminal?")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        server.close()


if __name__ == "__main__":
    main()
