"""protocol/channel.py — UDP socket wrapper with packet-loss / delay / corruption knobs.

Drop-in replacement for socket.socket on the sender or receiver side. All loss,
delay, and corruption is applied on OUTBOUND traffic (sendto). Inbound recvfrom
is pass-through, so the SENDER's loss rate drops data packets and the RECEIVER's
loss rate drops ACKs — clean separation of the two failure modes.

Each Channel has its own random.Random(seed). Two processes with the same seed
roll independent sequences (each on the events that pass through that side),
which keeps debug output reproducible across runs.
"""

import random
import socket
import struct
import time

from log import log

# Header peek format (must match packet.py): seq:uint32, ack:uint32, flags:uint8.
# We don't import Packet to keep Channel decoupled from protocol semantics.
_PEEK_FORMAT = ">IIB"
_PEEK_SIZE = struct.calcsize(_PEEK_FORMAT)
_FLAG_ACK = 1 << 0
_FLAG_FIN = 1 << 1


def _describe(data: bytes) -> dict:
    """Best-effort label for a packet so log lines are self-explanatory."""
    if len(data) < _PEEK_SIZE:
        return {"bytes": len(data)}
    seq, ack_num, flags = struct.unpack(_PEEK_FORMAT, data[:_PEEK_SIZE])
    if flags & _FLAG_ACK:
        return {"kind": "ACK", "ack_num": ack_num}
    return {"kind": "DATA", "seq": seq, "fin": bool(flags & _FLAG_FIN)}


class Channel:
    def __init__(
        self,
        sock: socket.socket,
        loss_rate: float = 0.0,
        delay_ms: float = 0.0,
        corrupt_rate: float = 0.0,
        seed: int = 1,
        label: str = "",
    ):
        self.sock = sock
        self.loss_rate = loss_rate
        self.delay_ms = delay_ms
        self.corrupt_rate = corrupt_rate
        self.rng = random.Random(seed)
        self.label = label  # "sender" or "receiver" — appears in CHAN_* log lines

    def sendto(self, data: bytes, addr) -> int:
        info = _describe(data)  # {kind, seq|ack_num, ...} — included in every CHAN_* line

        # Drop?
        if self.loss_rate > 0 and self.rng.random() < self.loss_rate:
            log("CHAN_DROP", side=self.label, **info)
            return len(data)  # caller can't tell — pretend the send succeeded

        # Corrupt?
        if self.corrupt_rate > 0 and self.rng.random() < self.corrupt_rate:
            data = self._flip_one_byte(data)
            log("CHAN_CORRUPT", side=self.label, **info)

        # Delay?
        if self.delay_ms > 0:
            time.sleep(self.delay_ms / 1000.0)

        return self.sock.sendto(data, addr)

    def _flip_one_byte(self, data: bytes) -> bytes:
        if not data:
            return data
        idx = self.rng.randrange(len(data))
        b = bytearray(data)
        b[idx] ^= 0xFF  # flip every bit in one byte — guaranteed to change checksum
        return bytes(b)

    # Pass-through methods so Channel can stand in for socket.socket
    def recvfrom(self, bufsize: int):
        return self.sock.recvfrom(bufsize)

    def settimeout(self, t):
        self.sock.settimeout(t)

    def bind(self, addr):
        self.sock.bind(addr)

    def close(self):
        self.sock.close()
