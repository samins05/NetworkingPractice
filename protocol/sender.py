"""Step 5 sender: stop-and-wait → sliding window (Go-Back-N).

Reliability scope for THIS step:
  - Up to W unACK'd packets in flight at once. W=1 is byte-identical to step 4.
  - Single timer for the OLDEST unACK'd packet, implemented as the ACK thread's
    socket timeout. On timeout: retransmit ALL packets currently in flight
    (Go-Back-N's defining feature). Bounded by MAX_RETRIES.
  - Cumulative ACKs from the receiver (`ack_num` = byte position the receiver
    has up to). Sender uses ack_num to advance `base`.
  - Two threads: ACK consumer (parses ACKs, slides window) + main (sends
    packets, blocks via condition variable when window is full).

Usage:
    python protocol/sender.py <input_file>
    python protocol/sender.py <input_file> --window-size 4
    python protocol/sender.py <input_file> --window-size 16 --loss-rate 0.1 --seed 42
"""

import argparse
import socket
import sys
import threading
from pathlib import Path

# Make sibling modules importable regardless of cwd.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from packet import Packet, MAX_PAYLOAD, FLAG_FIN  # noqa: E402
from log import log  # noqa: E402
from channel import Channel  # noqa: E402

DEST_HOST = "127.0.0.1"
DEST_PORT = 5005
RECV_BUFFER = 2048
RTO = 0.5  # 500ms retransmission timeout. Real TCP estimates RTT — we don't.
MAX_RETRIES = 10  # consecutive timeouts on the SAME window before giving up


class WindowState:
    """Shared state for sender main + ACK-consumer thread.

    All access guarded by self.cv (which wraps self.lock).
    """

    def __init__(self):
        self.base: int = 0          # oldest unACK'd byte offset (left bound)
        self.next_seq: int = 0      # next byte offset to send (right bound)
        self.inflight: dict = {}    # seq_num -> packed bytes (kept exact for retransmit)
        self.done: bool = False     # base reached file_size
        self.gave_up: bool = False  # exhausted MAX_RETRIES
        self.retry_count: int = 0   # consecutive timeouts; reset on every successful ACK
        self.lock = threading.Lock()
        self.cv = threading.Condition(self.lock) # lets sender thread wait when window full, wakes up when ACK processing advances window


def _win(state: "WindowState") -> str:
    """Compact window snapshot string: e.g. 'b=2048,n=4096,f=2'.
    Caller MUST hold state.lock — we read three fields without locking.
    """
    return f"b={state.base},n={state.next_seq},f={len(state.inflight)}"


def ack_loop(sock: Channel, state: WindowState, file_size: int) -> None:
    """ACK consumer thread.

    Owns: classifying incoming ACKs, advancing base, retransmitting on timeout
    (single Go-Back-N timer = the recvfrom socket timeout). Exits when the
    transfer is done, we give up, or the socket is closed by main.
    """
    while True:
        # Quick exit check before blocking on the next recv
        with state.cv:
            if state.done or state.gave_up:
                return

        try:
            ack_raw, _ = sock.recvfrom(RECV_BUFFER)
        except socket.timeout:
            # Timer fired. Retransmit window if non-empty.
            with state.cv:
                if state.done or state.gave_up:
                    return
                if not state.inflight:
                    continue  # nothing to retransmit yet
                state.retry_count += 1
                if state.retry_count > MAX_RETRIES:
                    log("GIVE_UP", after_retries=MAX_RETRIES, win=_win(state))
                    state.gave_up = True
                    state.cv.notify_all()
                    return
                log("TIMEOUT", attempt=state.retry_count, win=_win(state))
                # Go-Back-N: retransmit ALL packets in flight (in seq order).
                for seq in sorted(state.inflight.keys()):
                    try:
                        sock.sendto(state.inflight[seq], (DEST_HOST, DEST_PORT))
                    except OSError:
                        return  # socket closed mid-retransmit
                    log("RETRANSMIT", seq=seq, attempt=state.retry_count + 1, win=_win(state))
            continue
        except OSError:
            return  # socket closed (main exited)

        # Parse the ACK
        try:
            ack = Packet.unpack(ack_raw)
        except ValueError as e:
            # Corrupt ACK — ignore (don't burn retry budget; timer still ticks).
            log("DROP_ACK", reason=str(e))
            continue

        if not ack.is_ack:
            log("BAD_ACK_FLAGS", flags=ack.flags)
            continue

        with state.cv:
            an = ack.ack_num
            if an <= state.base:
                # Behind: receiver re-ACKing the cumulative position. Common under loss
                # (receiver re-ACKs when it sees out-of-order future packets, etc.).
                log("STALE_ACK", got=an, win=_win(state))
            elif an > state.next_seq:
                # Ahead of anything we've sent — shouldn't happen.
                log("BAD_ACK", got=an, win=_win(state))
            else:
                # In range: advance the window.
                state.base = an
                # Drop completed entries from inflight.
                for seq in list(state.inflight.keys()):
                    if seq < state.base:
                        del state.inflight[seq]
                state.retry_count = 0  # progress reset the retry budget
                log("ACK", ack_num=an, win=_win(state))
                if state.base >= file_size:
                    state.done = True
                state.cv.notify_all()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="TCP-over-UDP sender (step 5)")
    p.add_argument("input", help="path to input file")
    p.add_argument("--window-size", type=int, default=1,
                   help="max unACK'd packets in flight (1 = stop-and-wait)")
    p.add_argument("--loss-rate", type=float, default=0.0,
                   help="prob. of dropping each outbound data packet [0.0-1.0]")
    p.add_argument("--delay-ms", type=float, default=0.0,
                   help="artificial delay before each outbound send")
    p.add_argument("--corrupt-rate", type=float, default=0.0,
                   help="prob. of flipping a random byte before send [0.0-1.0]")
    p.add_argument("--seed", type=int, default=1,
                   help="seed for the channel's PRNG (reproducible runs)")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    path = Path(args.input)
    data = path.read_bytes()
    file_size = len(data)
    print(
        f"[sender] sending {file_size} bytes from {path.name} "
        f"(W={args.window_size}, RTO={RTO}s, max_retries={MAX_RETRIES}, "
        f"loss={args.loss_rate}, delay_ms={args.delay_ms}, "
        f"corrupt={args.corrupt_rate}, seed={args.seed})"
    )

    real_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    real_sock.settimeout(RTO)  # makes recvfrom raise socket.timeout after RTO seconds
    sock = Channel(
        real_sock,
        loss_rate=args.loss_rate,
        delay_ms=args.delay_ms,
        corrupt_rate=args.corrupt_rate,
        seed=args.seed,
        label="sender",
    )

    state = WindowState()
    ack_thread = threading.Thread(
        target=ack_loop, args=(sock, state, file_size), daemon=True
    )
    ack_thread.start()

    try:
        offset = 0
        while offset < file_size:
            chunk = data[offset : offset + MAX_PAYLOAD]
            is_last = (offset + len(chunk)) >= file_size
            flags = FLAG_FIN if is_last else 0
            seq = offset
            pkt = Packet(seq_num=seq, ack_num=0, flags=flags, payload=chunk)
            raw = pkt.pack()

            with state.cv:
                # Block while window is full.
                while len(state.inflight) >= args.window_size and not state.gave_up:
                    state.cv.wait()
                if state.gave_up:
                    break
                sock.sendto(raw, (DEST_HOST, DEST_PORT))
                state.inflight[seq] = raw
                state.next_seq = seq + len(chunk)
                log("SEND", seq=seq, len=len(chunk), fin=is_last, win=_win(state))

            offset += len(chunk)

        # All sent — wait for everything to be ACK'd.
        with state.cv:
            while not state.done and not state.gave_up:
                state.cv.wait()

        if state.gave_up:
            print(
                f"[sender] aborting: gave up after {MAX_RETRIES} retries on base={state.base}",
                file=sys.stderr,
            )
            sys.exit(1)

        print("[sender] transfer complete")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
