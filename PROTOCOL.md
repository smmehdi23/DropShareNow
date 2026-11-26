# DSNP v1 - DropShareNow Protocol Specification

Intended to be precise enough for another group to implement a compatible sender, receiver or rendezvous server.

## 1. Transport and framing

* All DSNP traffic runs over **TCP** (stream sockets, IPv4). There are three connection types:
  1. receiver/sender -> **rendezvous server** (default TCP 5000): control only;
  2. receiver -> **sender direct port** (e.g. TCP 6000): file DATA/ACK (full file in `star` mode, or assigned chunk slice in `p2p` mode);
  3. peer-to-peer swarm links: in `p2p` mode the file's chunks are divided evenly across all `N` receivers (`S` sends each receiver its assigned slice `[chunk_start, chunk_end)` so `S` uploads only 1× the file), and receivers then connect directly to each other (`HELLO{role:"peer-receiver"}`) to exchange their slices until every receiver holds all chunks and verifies SHA-256.
* TCP delivers a byte stream, not messages. Every message is `header || payload`; a reader MUST read exactly 10 header bytes, then exactly `length` payload bytes.
* Byte order is network (big-endian). Python format `!BBII`.

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 0 | 1 | Version | MUST be `1`; any other value -> `ERROR 1` and close |
| 1 | 1 | Type | Table 2 |
| 2 | 4 | Sequence | DATA: chunk index from 0. ACK: highest chunk index received in order. PING/PONG: probe number. Otherwise 0 |
| 6 | 4 | Length | Payload bytes, 0..4 194 304 (4 MiB). Larger -> `ERROR 1` |

Control payloads are compact UTF-8 JSON **objects**. DATA payload is raw file bytes (chunk size 65 536; the last chunk may be shorter).
Example `JOIN` header: `01 04 00000000 00000024` = version 1, JOIN, seq 0, 36 payload bytes.

## 2. Message types (Table 2)

| Code | Type | Direction | JSON payload fields |
|---:|---|---|---|
| 1 | HELLO | node -> server, server -> node; receiver -> sender | node: `{"role":"sender"\|"receiver"}`; server: `{"server":"DSNP/1"}`; direct link: `{"role":"data-receiver","listen_port":int}` |
| 2 | FILE_OFFER | sender -> server | `name, size, sha256, mode("star"|"p2p"), receivers(1..50), ack_every(1..64), listen_port(1..65535)`, optional `fixed_code` (only if server started with `--allow-fixed-codes`) |
| 3 | CODE | server -> sender | `{"code":"6 chars from A-Z minus I,O + 2-9"}` |
| 4 | JOIN | receiver -> server | `{"code":..., "listen_port":int}` |
| 5 | ACCEPT | server -> receiver; sender -> receiver (direct) | `name, size, sha256, ack_every, total` (+ `mode` from server) |
| 6 | REJECT | reserved | not emitted by v1; rejections use ERROR |
| 7 | PEER_LIST | server -> receiver | `parent_ip, parent_port, children, self ("R1".."Rn"), peers` (see below) |
| 8 | DATA | sender -> receiver | raw bytes; Sequence = chunk index |
| 9 | ACK | receiver -> sender | empty payload; Sequence = cumulative highest chunk received |
| 10 | DONE | see sequences | `{"ok":true,...}` / `{"chunks":n}` / server->sender `{"receivers":n,"ctrl_bytes":n}` |
| 11 | ERROR | any -> any | `{"code":int,"text":str}` |
| 12 | START | server -> sender | `{"children":N,"peers":[...]}` |
| 13 | PING | sender/receiver -> server | empty; Sequence = probe id |
| 14 | PONG | server -> node | echoes PING payload and Sequence |

`peers` is the session topology: a list of `{"name","role","ip","port","parent"}` objects (plus `chunk_start`, `chunk_end`, `chunk_count` per receiver in `p2p` mode). The sender is `S` (parent `null`), receivers are `R1..Rn` in join order. In `star` mode every receiver downloads all chunks directly from `S`; in `p2p` mode `S` divides the `total` chunks evenly across `R1..Rn` (1× sender upload), and each receiver exchanges its assigned slice directly with the other `N-1` receivers. `HELLO.listen_port`, `HELLO.name`, `PEER_LIST.self/peers` and `START.peers` are informational/swarm metadata. A node MUST ignore unknown JSON fields, so these additions stay compatible with v1 implementations that omit them.

## 3. Status and error codes (Table 3)

The protocol has one status path: **success = the expected next message type**; **failure = ERROR** with a numeric code.

| Code | Name | Raised when | Action on receipt |
|---:|---|---|---|
| 1 | BAD_MESSAGE | wrong version, unknown type, length > 4 MiB, non-JSON/non-object payload, wrong message for current state, DATA out of order | Sender of the bad message gets ERROR; connection closed; session failed if it was running |
| 2 | INVALID_CODE | JOIN with unknown code, or fixed code already in use | Receiver aborts, no partial file |
| 3 | EXPIRED_CODE | code unused for `ttl` s (default 300) or session already ended | Receiver aborts; sender creates a new session |
| 4 | SESSION_FULL | session not `waiting` or already has `receivers` joined | Receiver aborts |
| 5 | CHECKSUM_MISMATCH | received size or SHA-256 differs from FILE_OFFER | Receiver deletes `.part` file and reports ERROR |
| 6 | TIMEOUT | no message within timeout (stall 30 s; ACK 5 s) | Sender retransmits window up to 3 times, then fails with this code |
| 7 | PEER_DISCONNECTED | socket closed/reset, or another participant failed | Server removes session, ERRORs every remaining participant; receivers delete `.part` |

## 4. Legal message sequences

**Sender <-> Server**
1. S->Srv `HELLO{role:sender}`; Srv->S `HELLO`
2. optional repeated S->Srv `PING` / Srv->S `PONG` (RTT probes, 10 used by the reference sender)
3. S->Srv `FILE_OFFER`; Srv->S `CODE` (or `ERROR 1/2`)
4. wait; Srv->S `START{children}` once all receivers joined (or `ERROR 3` on TTL expiry)
5. after all direct transfers: S->Srv `DONE`; Srv->S `DONE{receivers,ctrl_bytes}` when every receiver also sent DONE

**Receiver <-> Server**
1. R->Srv `HELLO{role:receiver}`; Srv->R `HELLO`
2. R->Srv `JOIN`; Srv->R `ACCEPT` (or `ERROR 2/3/4`)
3. Srv->R `PEER_LIST` when the session is full
4. after verified file: R->Srv `DONE{ok,bytes}`

**Sender <-> Receiver (direct, per receiver, one TCP connection)**
1. R->S `HELLO{role:data-receiver}`; S->R `ACCEPT{name,size,sha256,ack_every,total}`
2. repeat: S sends up to `ack_every` DATA chunks (seq n..n+k-1); R writes them in order and replies `ACK(seq=n+k-1)` after every `ack_every`-th chunk and after the last chunk
3. S->R `DONE{chunks}`; R verifies size and SHA-256; R->S `DONE{ok,bytes}`

Any other message in a state -> `ERROR 1`. Anything after `ERROR` -> close.

## 5. Reliability rules

* DATA with `seq < expected` (retransmission) is dropped and re-ACKed with `expected-1`; `seq > expected` -> `ERROR 1`.
* The sender waits up to 5 s for the ACK; on timeout it resends the whole unacknowledged window, at most 3 times (4 transmissions total).
* The receiver's idle timeout is `ack_timeout x (retries+2)` so that it outlives the sender's retry budget.
* If one direct transfer fails, the sender sets an abort flag and sends `ERROR 7` to every other receiver instead of `DONE`.

## 6. Security and limits

No authentication or encryption (declared limitation; TLS would be the production fix). The code is 6 characters from a 32-symbol alphabet (32^6 ~ 1.07x10^9 combinations) and expires after the TTL. Receivers strip directories from the offered filename (`Path(name).name`) to prevent path traversal.
