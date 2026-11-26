# DropShareNow

DropShareNow is the CS-327 file-distribution project using both client-server (`star`) and peer-to-peer (`p2p`) topologies. It uses a custom application-layer protocol over raw Python TCP sockets. The rendezvous server stores session metadata and peer addresses only; file bytes travel directly between sender and receivers.

## Files

- `dsnp.py`: exact DSNP v1 framing, message types, errors, safe stream reads, and connection locks.
- `server.py`: in-memory rendezvous sessions, codes, TTL, topology, cleanup, logs, and control messages.
- `sender.py`: sender node, RTT measurement, parallel direct streams, ACK windows, and retries.
- `receiver.py`: receiver node, parent/child forwarding, temporary files, checksum verification, and fault hooks.
- `api.py`: standard-library browser bridge that starts sender/receiver jobs and reports status.
- `selftest.py`: real localhost TCP integration checks.
- `bench.py`: repeated measurements written to `results.csv`.
- `plot.py`: `summary.csv`, `summary.md` (paste-ready table) and time/throughput graphs, grouped by `ack_every`.
- `sustainability.py`: byte-saving and projection arithmetic from `results.csv` (assumptions are arguments).
- `failure_demo.py`: scripted kill-the-middle-receiver rehearsal that prints error codes, timestamps and cleanup evidence.
- `PROTOCOL.md`: complete DSNP v1 specification.
- `web/`: React/Vite frontend with Send and Receive workflows and protocol explanations. It is a browser control-panel prototype; raw TCP remains in the Python nodes.

Python 3.10+ (tested on 3.13) and the standard library are enough for networking. Matplotlib is needed only for graphs. Full protocol specification: `PROTOCOL.md`.

## DSNP v1 specification

Every message starts with a 10-byte network-order header: `struct.Struct('!BBII')`.

| Field | Bytes | Meaning |
| --- | ---: | --- |
| Version | 1 | Always `1` |
| Type | 1 | Message type below |
| Sequence | 4 | DATA/ACK chunk number; otherwise zero |
| Payload length | 4 | JSON or raw DATA length; maximum 4 MiB |

Types are `HELLO=1`, `FILE_OFFER=2`, `CODE=3`, `JOIN=4`, `ACCEPT=5`, `REJECT=6`, `PEER_LIST=7`, `DATA=8`, `ACK=9`, `DONE=10`, `ERROR=11`, `START=12`, `PING=13`, and `PONG=14`. Control messages use compact UTF-8 JSON. DATA is raw bytes. Error codes are `1 bad message`, `2 invalid code`, `3 expired code`, `4 session full`, `5 checksum mismatch`, `6 ACK timeout`, and `7 peer disconnected`.

TCP is a byte stream, so the implementation reads the complete header and then exactly the declared payload. It uses `sendall`, `TCP_NODELAY`, a send lock per connection, `select` for message-start timeouts, 64 KiB chunks, ACK windows up to 64, and three retries after the initial send.

## Run on three hosts

Use a LAN, hotspot, or VirtualBox host-only/bridged network. Do not use `127.0.0.1` for the final demonstration. On each host find its address with `ipconfig` (Windows) or `ip addr` (Linux). Allow TCP port `5000` for the rendezvous server and a fixed range such as `6000-6010` for direct peer connections.

### Host 1: rendezvous server

```powershell
py server.py --host 0.0.0.0 --port 5000 --log dropshare-server.log
```

### Host 1: sender

```powershell
py sender.py --server HOST1_IP --port 5000 --file source.bin --receivers 2 --listen-port 6000
py sender.py --server HOST1_IP --port 5000 --file source.bin --receivers 2 --listen-port 6000 --mode p2p
```

The sender prints a six-character code. Give the code to all receivers. In `star` mode every receiver downloads the full file directly from the sender. In `p2p` mode the sender splits the file's 64 KiB chunks evenly across all receivers (e.g., 512 KiB = 8 chunks across 4 receivers -> 2 chunks each from the sender, 1× total upload), and the receivers then share their chunks peer-to-peer until every receiver has all chunks and verifies the full SHA-256.

### Hosts 2 and 3: receivers

```powershell
py receiver.py --server HOST1_IP --port 5000 --code CODE --out received --listen-port 6001
```

A receiver must be reachable by its parent. If Windows Firewall prompts, allow Python on the private network. A phone hotspot or VirtualBox host-only adapter is often easier than an isolated campus Wi-Fi network.

### React frontend

Start the browser bridge from the project root in one terminal:

```powershell
python api.py
```

The bridge listens on `127.0.0.1:8000` because only the browser on the same laptop needs it; DSNP traffic still uses the LAN.

On the same laptop, start the frontend in another terminal:

```powershell
cd web
npm install
npm run dev
```

Open the local URL printed by Vite. Enter the server IP and port, then use Send to choose a file, mode (star or P2P), receiver count, sender data port and ACK window, or Receive to enter a code, listen port and output folder. Run `api.py` on each laptop that uses the frontend; the DSNP rendezvous server still runs separately on the server laptop. In P2P mode every receiver's listen port must be reachable by the next peer (allow it in the firewall).

While a transfer runs, the Live Transfer panel updates every 0.4 s with: status, chunks done/total, live and average speed, elapsed time, RTT to the server, retransmitted windows (sender) or duplicate chunks (receiver), chunks forwarded to the next peer (P2P), a topology map showing who sends chunks to whom with per-link progress and speed, a hosts table (name, role, IP:port, parent, state, chunks, speed), the expected and computed SHA-256, final results (time, Mbit/s, sender bytes, server control bytes) and a timestamped event log. Stop closes the node's sockets, which the other peers see as `PEER_DISCONNECTED (7)`.

## Tests

Run the verified localhost integration set:

```powershell
py selftest.py
```

The test uses real TCP sockets and checks three-receiver star mode and an ACK window of eight. Localhost tests do not satisfy the required independent-host demonstration.

## Measurements

Start the server with fixed codes enabled for benchmarking:

```powershell
py server.py --allow-fixed-codes --log benchmark-server.log
```

Start one receiver daemon per required receiver host. The daemon retries short-lived invalid/full sessions and deletes each verified result after a run:

```powershell
py receiver.py --server HOST1_IP --port 5000 --code BENCH01 --out benchmark-received --daemon --listen-port 6001
```

Run the sender-host benchmark:

```powershell
py bench.py --server HOST1_IP --port 5000 --sizes 1 10 100 --max-receivers 4 --trials 5 --ack-every 1 --results results.csv
py bench.py --server HOST1_IP --port 5000 --sizes 10 --max-receivers 4 --trials 5 --ack-every 8 --results results.csv   # second condition (design tension)
py sustainability.py --input results.csv --size-mb 10 --receivers 3 --kwh-per-gb <cited value>
py -m pip install matplotlib
py plot.py --input results.csv --summary summary.csv --graphs graphs
```

`results.csv` gets one row per **successful** transfer (status `PASS`, SHA-256 verified) from every program. Failed or stopped transfers are only shown in the UI log/terminal and must be repeated. Rows come from: `bench.py` (`source=bench`), the browser bridge `api.py` (`source=ui`), and the `sender.py`/`receiver.py` CLIs (`source=cli`; daemon receivers write `source=bench`). Pass `--results ''` to turn it off. Each laptop writes its own rows, from its own point of view (`role=sender` or `receiver`), so copy every laptop's file if you need the receiver side. The columns are:

| Group | Columns |
| --- | --- |
| Run | `timestamp`, `source`, `role`, `status` (always PASS), `error` (empty), `code`, `mode` (star/p2p), `trial` |
| File | `file_name`, `file_bytes`, `size_mb`, `sha256`, `verified`, `chunk_size`, `chunks_total`, `chunks_done` |
| Performance | `receivers`, `ack_every`, `seconds`, `mbps` (Mbit/s), `mb_per_s` (MB/s), `rtt_ms`, `sender_bytes`, `sender_recv_bytes`, `server_ctrl_bytes`, `retransmits`, `duplicates`, `forwarded` |
| Network | `server`, `local_ip`, `local_port`, `node` (S/R1/R2...), `parent` (who sent this node its chunks, with IP:port), `peers` (full topology `R2=ip:port<-R1`), `receiver_chunks` (sender: chunks confirmed per receiver), `saved_path` |

Sender `seconds` runs from START to the server's final DONE. Receiver `seconds` runs from opening the parent data link to verification. For the failure demonstration use the UI event log, terminal output and `dropshare-server.log`, because failed runs are not written to the CSV. If `results.csv` is open in Excel, the row goes to `results.pending.csv` instead of being lost. An older `results.csv` is upgraded to the new header automatically. `plot.py` and `sustainability.py` use only `source=bench`, `role=sender`, `PASS` rows, so UI and CLI rows never skew the statistics.

The required experiment is 3 file sizes x 4 receiver counts x 5 trials = 60 rows for `ack_every=1`, plus the `ack_every=8` comparison rows (the rubric asks for at least two conditions). The receiver daemons must use the same code as `bench.py --code` (default `BENCH01`). Never invent missing measurements. Report average, minimum, maximum, standard deviation, RTT, throughput, sender bytes, and server control bytes.

## Wireshark evidence

Capture traffic between two hosts with `tcp.port == 5000` for control traffic or the sender's fixed direct port for DATA. Annotate one packet as link frame header, IP datagram with source/destination addresses, TCP segment with source/destination ports, and DSNP payload. The DSNP header is the first 10 bytes inside the TCP payload. Save the capture and screenshot with the report.

## Report checklist

The final report must contain: introduction and Option E; complete DSNP message tables and legal sequences; three-host diagram and IP plan; implementation and TCP justification for reliability, throughput, timing, and security; Wireshark encapsulation evidence; five-repeat measurements with a comparison graph; at least three measured design tensions; sustainability arithmetic; the middle-receiver failure demonstration; signed contributions; references; and an appendix declaring AI assistance.

Use honest placeholders until evidence exists, for example `[MEASURE STAR 10 MB, N=2, TRIAL 1]`. Explain the delay model using processing, queueing, transmission, and propagation delay. On a LAN, propagation is usually small; sender upload, queueing, disk/hash work, and ACK waiting can dominate. Star sends approximately N file copies from the sender.

## Evidence still required from students

- `ipconfig` or `ip addr` output for all three hosts.
- Network diagram with IP addresses and ports.
- Successful star runs on independent hosts.
- Annotated Wireshark capture.
- `results.csv`, `summary.csv`, and graphs from five trials.
- Log and capture showing a receiver failure during a star transfer.
- Sustainability calculation based on the group's measured bytes.
- Signed individual contribution table and AI-use appendix.

## Failure demonstration

Rehearse locally with `py failure_demo.py`. For the graded demo, run three real hosts, start a 100 MB transfer with `--receivers 3`, stop the middle receiver (Ctrl+C or disable its network adapter) and keep the sender log, `dropshare-server.log` and a Wireshark capture. Expected: sender raises `PEER_DISCONNECTED (7)`, the other receivers get `ERROR 7`, `.part` files are deleted, the session is removed.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Invalid code | Use the exact six-character code; dashes and spaces are ignored. |
| Expired code | Create a new sender session; waiting codes expire after the configured TTL. |
| Receiver cannot connect to parent | Check the parent's advertised listen port and firewall/private-network rule. |
| Session full | The sender's receiver count has already been reached. |
| Peer disconnected | Check that every host remains running and reachable during the transfer. |
| No Wireshark DATA | Capture the direct sender/peer port, not only port 5000. |

No encryption is implemented. This is a declared limitation; TLS would be the appropriate production improvement, but adding it would change the measured transport overhead.
