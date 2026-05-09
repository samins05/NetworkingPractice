# NetworkingPractice — TCP-over-UDP

A learning project building TCP-style reliability on top of UDP, in **Python 3**, **incrementally**. Each step is coded and tested before moving to the next so cause-and-effect is visible (e.g., "ACKs do nothing without timeouts").

Full plan: `C:\Users\GOLAM SARWAR\.claude\plans\we-are-desgining-a-transient-otter.md`

## Locked-in design decisions
- No connection handshake (no SYN/SYN-ACK/ACK or FIN teardown). Sender and receiver assume the connection is open. End-of-stream is signaled by the **FIN flag** on the last data packet.
- Payload model: **file transfer**. Sender chunks a file, receiver reassembles. Verified with SHA-256.
- 12-byte header, big-endian, fixed across all steps:
  - `seq_num` uint32 — byte offset (TCP-style)
  - `ack_num` uint32 — next expected byte offset
  - `flags` uint8 — bit0=ACK, bit1=FIN
  - `payload_len` uint16
  - `checksum` uint8 — sum-mod-256 of (header-with-checksum-zeroed + payload)
- Max payload 1024 bytes per packet.
- Localhost only: `127.0.0.1:5005`.

## Project layout
```
protocol/
  packet.py     # Header + (un)pack + checksum. Frozen across steps.
  sender.py     # Grows: one-shot UDP -> stop-and-wait -> sliding window
  receiver.py   # Grows in parallel
  channel.py    # Loss/delay simulation wrapper (added in step 4)
tools/
  make_testfile.py  # Deterministic test file generator
  measure.py        # Throughput sweep harness (step 6)
tests/
  sample_small.bin  # 10KB deterministic
```

## Status

| Step | Description | Status |
|------|-------------|--------|
| 1 | Basic UDP send/recv | done |
| 2 | Packet framing + seq/ACK (clean channel only) | done |
| 3 | Stop-and-Wait: timeouts + retransmission + dup detection + logger | done |
| 4 | Channel loss/delay/corruption simulation + verified retransmit path | done |
| 5 | Sliding window (Go-Back-N), sender side — threaded ACK consumer | done |
| 6 | Throughput vs window size measurement | next |
| 7 | (Optional) Selective Repeat | pending |

## Current behavior (end of step 5)
- **Sender** (`protocol/sender.py`): sliding window (Go-Back-N), W configurable via `--window-size` (default 1 = stop-and-wait, byte-identical to step 4). Two threads share a `WindowState`:
  - **ACK-consumer thread** (`ack_loop`): blocks on `recvfrom`. On `socket.timeout`: retransmits ALL packets in `inflight` (Go-Back-N's defining move). Bounded by `MAX_RETRIES=10` consecutive timeouts on the same window. On valid ACK: classifies `ack_num` as STALE (`<= base`), BAD (`> next_seq`), or in-range; advances `base` if in-range and notifies main via `cv`.
  - **Main**: per chunk, takes lock, waits on `cv` while `len(inflight) >= W`, then sends and adds to `inflight[seq] = packed_bytes`. After last chunk, waits for `done` (base reaches file_size).
  - Single timer = the ACK thread's `recvfrom` socket timeout. Implicit, no `threading.Timer` needed.
- **Receiver** (`protocol/receiver.py`): unchanged from step 4. Cumulative ACKs (`ack_num = expected_seq`) and silent drop on `seq > expected`. This is a valid (if conservative) GBN receiver — sender will time out and retransmit, which always produces correct transfers.
- **Channel** (`protocol/channel.py`): unchanged from step 4. Drop / corrupt / delay outbound traffic.
- **Logger** (`protocol/log.py`): single `log(event, **fields)` writing tab-separated lines to stderr with millisecond timestamps. Sender events: `SEND`, `ACK`, `STALE_ACK`, `BAD_ACK`, `BAD_ACK_FLAGS`, `DROP_ACK`, `TIMEOUT`, `RETRANSMIT`, `GIVE_UP`. Receiver events: `RECV`, `ACK_SEND`, `DUP_RECV`, `FUTURE_DROP`, `DROP_DATA`. Channel events: `CHAN_DROP`, `CHAN_CORRUPT` (apply to both sides via the `side=sender|receiver` field).
- **Log format conventions (post step 5):**
  - **Channel events** (`channel.py::_describe`) always identify what was dropped/corrupted: `CHAN_DROP side=sender kind=DATA seq=1024 fin=False` for data, `CHAN_DROP side=receiver kind=ACK ack_num=2048` for ACKs. The Channel struct-unpacks the first 9 bytes (`>IIB` = seq/ack/flags) of every outbound datagram to label the event — keeps Channel decoupled from Packet while still giving readable logs.
  - **Sender events** include `win=b=B,n=N,f=F` on every event that runs under the lock — `b`ase, `n`ext_seq, `f`-light count. Read vertically: `b` should march forward as ACKs arrive; `f` oscillates between full window and 0. Helper: `sender.py::_win(state)`. Stagnant `b` over multiple events = something is stuck = expect a TIMEOUT.
- **Verified scenarios (all hash-match):**
  - W=1, no loss: byte-identical SEND/ACK alternation (stop-and-wait equivalent).
  - W=4, no loss: 4 SENDs back-to-back before any ACK, then pipeline fills/drains as ACKs flow.
  - W=4, sender `--loss-rate 0.3`: TIMEOUT triggers a burst of 4 RETRANSMITs in seq order; ~4.6s for 10 KB.
  - W=16, both sides `--loss-rate 0.1`: ~1.5s for 10 KB, hash matches.
- **Known footgun:** the receiver is stateful within a transfer. If the sender is killed mid-transfer, the receiver's `expected_seq` is still wherever the abandoned transfer left it. Starting a new transfer at `seq=0` then looks like ancient duplicates and won't progress. Workaround: kill and restart the receiver between aborted runs. Not a bug for normal use (sender completes or hits GIVE_UP cleanly).

## Run it
Two terminals, project root as cwd.

**Baseline (clean):**
```
# Terminal 1 (start first)
python protocol/receiver.py tests/out.bin

# Terminal 2
python protocol/sender.py tests/sample_small.bin --window-size 4
```

**Stress (loss + sliding window — useful for reading the log):**
```
# Terminal 1
python protocol/receiver.py tests/out.bin --loss-rate 0.1 --seed 17

# Terminal 2
python protocol/sender.py tests/sample_small.bin --window-size 4 --loss-rate 0.3 --seed 7
```

**Verify hash matches:**
```
python -c "import hashlib; h=lambda p: hashlib.sha256(open(p,'rb').read()).hexdigest(); print(h('tests/sample_small.bin') == h('tests/out.bin'))"
```

CLI flags on both sender and receiver: `--loss-rate`, `--delay-ms`, `--corrupt-rate`, `--seed`. Sender additionally has `--window-size` (default 1).

## Conventions
- Both scripts insert their own dir on `sys.path` so `from packet import ...` works regardless of cwd.
- Use `python -u` to disable output buffering when running in background for verification.
- Per-step learning notes belong in `README.md` (not yet created); CLAUDE.md is project context only.
- **Type annotations on socket-receiving helpers say `sock: Channel`**, not `socket.socket`. The functions actually receive a `Channel` (which wraps a real socket); duck typing made the old annotation work but it lied. Keep `Channel` if you add new helpers.
- **Variable naming:** in `main()` the variable `sock` is intentionally a `Channel`, not a `socket.socket`. The raw OS socket is named `real_sock` and lives only briefly before being wrapped. Don't get them mixed up — the rest of the code only ever talks to the Channel.

## Operational gotchas
- **Port 5005 stuck bound after a crash:** if a receiver process was killed forcefully (or a previous CI/agent run left one orphaned), `bind()` fails with `WinError 10048`. Check `tasklist | grep -i python`, then `taskkill //PID <pid> //F` (note the double slashes — Git Bash on Windows escapes path-like flags).
- **Aborted sender → confused receiver:** the receiver is long-running and stateful within a transfer. If you Ctrl+C the sender mid-transfer, the receiver's `expected_seq` is stuck wherever the abandoned run left it. Starting another transfer makes the new `seq=0` look like ancient duplicates → STALE_ACK loop, eventually GIVE_UP. Workaround: restart the receiver after any aborted run.
- **Verifying hash:** `python -c "import hashlib; h=lambda p: hashlib.sha256(open(p,'rb').read()).hexdigest(); print(h('tests/sample_small.bin') == h('tests/out.bin'))"` — keep it as a one-liner, no need for a separate script.
- **Reproducibility:** pass `--seed N` to both sides. Same seed = same drop pattern across runs. Default `--seed 1`.

## Coming up in step 6 (throughput measurement)
Goal: prove sliding window beats stop-and-wait under loss with actual numbers.
- New harness `tools/measure.py` that orchestrates sender + receiver subprocesses, sweeps `--window-sizes 1,2,4,8,16,32,64` × `--loss-rates 0,0.01,0.05,0.1`, records elapsed wall-clock per transfer, writes a CSV with `goodput_kbps`.
- **Important caveat to design around:** localhost is too fast for window size to matter without artificial latency. Need to add `--delay-ms 50` (already wired up in `channel.py`) so the bandwidth-delay product is non-trivial. Without it, W=1 vs W=64 will both finish in milliseconds and the experiment proves nothing.
- Use a ~5 MB file (generate with `tools/make_testfile.py tests/sample_large.bin 5000000`) so each run takes 5–30 s — long enough to dominate startup noise, short enough to iterate.
- Expected plot shape: at 0% loss, goodput rises with W then plateaus; at higher loss W=1 is dramatically slower; at very high loss + large W, goodput plateaus or regresses (GBN's "retransmit everything" gets expensive).
