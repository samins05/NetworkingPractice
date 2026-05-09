"""Step 4 receiver: long-running with duplicate detection, plus a Channel
wrapper that can drop / corrupt / delay outbound ACKs for testing.

Reliability scope for THIS step:
  - Same dup-detection logic as step 3 (== expected: write+ACK,
    < expected: re-ACK without rewriting, > expected: drop).
  - All outbound ACKs go through a Channel — when --loss-rate > 0,
    sendto silently drops with that probability, exercising the
    "ACK was lost" recovery path on the sender side.
  - 0.5s settimeout poll lets Ctrl+C deliver cleanly on Windows.

Each new transfer overwrites the output file.

Usage:
    python protocol/receiver.py <output_file>
    python protocol/receiver.py <output_file> --loss-rate 0.3
    python protocol/receiver.py <output_file> --loss-rate 0.3 --seed 42
"""

import argparse
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from packet import Packet, FLAG_ACK  # noqa: E402
from log import log  # noqa: E402
from channel import Channel  # noqa: E402

HOST = "127.0.0.1"
PORT = 5005
BUFFER_SIZE = 2048


def receive_one_transfer(sock: Channel, out_path: Path) -> int:
    """Block until a complete transfer is received (FIN observed).
    Returns total bytes written.
    """
    expected_seq = 0
    f = None
    try:
        while True:
            try:
                raw, addr = sock.recvfrom(BUFFER_SIZE)
            except socket.timeout:
                # Periodic wake-up so Python can deliver SIGINT on Windows.
                continue

            try:
                pkt = Packet.unpack(raw)
            except ValueError as e:
                log("DROP_DATA", reason=str(e))
                continue

            if pkt.seq_num == expected_seq:
                # In-order — open file lazily, write, ACK.
                if f is None:
                    f = out_path.open("wb")
                f.seek(pkt.seq_num)
                f.write(pkt.payload)
                log("RECV", seq=pkt.seq_num, len=len(pkt.payload), fin=pkt.is_fin)

                expected_seq = pkt.seq_num + len(pkt.payload)
                ack = Packet(seq_num=0, ack_num=expected_seq, flags=FLAG_ACK, payload=b"")
                sock.sendto(ack.pack(), addr)
                log("ACK_SEND", ack_num=expected_seq)

                if pkt.is_fin:
                    return expected_seq

            elif pkt.seq_num < expected_seq:
                # Duplicate — sender's earlier ACK was lost; re-ACK without rewriting.
                ack = Packet(seq_num=0, ack_num=expected_seq, flags=FLAG_ACK, payload=b"")
                sock.sendto(ack.pack(), addr)
                log("DUP_RECV", seq=pkt.seq_num, expected=expected_seq, re_ack=expected_seq)

            else:  # pkt.seq_num > expected_seq
                # Future packet — sliding window territory (step 5). Just drop for now.
                log("FUTURE_DROP", seq=pkt.seq_num, expected=expected_seq)

    finally:
        if f is not None:
            f.close()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="TCP-over-UDP receiver (step 4)")
    p.add_argument("output", help="path to output file")
    p.add_argument("--loss-rate", type=float, default=0.0,
                   help="prob. of dropping each outbound ACK [0.0-1.0]")
    p.add_argument("--delay-ms", type=float, default=0.0,
                   help="artificial delay before each outbound send")
    p.add_argument("--corrupt-rate", type=float, default=0.0,
                   help="prob. of flipping a random byte before send [0.0-1.0]")
    p.add_argument("--seed", type=int, default=1,
                   help="seed for the channel's PRNG (reproducible runs)")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    out_path = Path(args.output)
    real_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    real_sock.bind((HOST, PORT))
    # Short timeout so blocking recvfrom() periodically returns control to
    # Python, allowing Ctrl+C / SIGINT to be processed (Windows quirk).
    real_sock.settimeout(0.5)
    sock = Channel(
        real_sock,
        loss_rate=args.loss_rate,
        delay_ms=args.delay_ms,
        corrupt_rate=args.corrupt_rate,
        seed=args.seed,
        label="receiver",
    )
    print(
        f"[receiver] listening on {HOST}:{PORT}, writing each transfer to {out_path} "
        f"(loss={args.loss_rate}, delay_ms={args.delay_ms}, corrupt={args.corrupt_rate}, seed={args.seed})"
    )
    print("[receiver] Ctrl+C to stop")

    transfer_num = 0
    try:
        while True:
            transfer_num += 1
            print(f"[receiver] --- transfer #{transfer_num}: waiting for first packet ---")
            total = receive_one_transfer(sock, out_path)
            print(f"[receiver] transfer #{transfer_num} complete: {total} bytes -> {out_path}")
    except KeyboardInterrupt:
        print("\n[receiver] shutting down")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
