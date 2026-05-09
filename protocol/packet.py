"""Packet header + framing.

12-byte fixed header, big-endian (network byte order):
    seq_num    : uint32  byte-offset of this packet's first payload byte
    ack_num    : uint32  next byte-offset the receiver expects (cumulative)
    flags      : uint8   bit0 = ACK, bit1 = FIN
    payload_len: uint16  number of payload bytes following the header
    checksum   : uint8   sum of (header-with-checksum=0 + payload) mod 256

The header layout is fixed now and won't change across steps 2-7. Only the
sender/receiver state machines around it grow.
"""

import struct
from dataclasses import dataclass

# struct format: > = big-endian, I = uint32, B = uint8, H = uint16
HEADER_FORMAT = ">IIBHB"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 12 bytes
MAX_PAYLOAD = 1024  # well under typical MTU; leaves headroom for header+IP+UDP

# Flag bits
FLAG_ACK = 1 << 0
FLAG_FIN = 1 << 1


def _checksum(data: bytes) -> int:
    # Simple sum-mod-256. Weak but enough to catch a single byte flip in step 4.
    return sum(data) & 0xFF


@dataclass
class Packet:
    seq_num: int
    ack_num: int
    flags: int
    payload: bytes

    def pack(self) -> bytes:
        payload_len = len(self.payload)
        # Compute checksum over (header with checksum byte = 0) + payload.
        header_zero = struct.pack(
            HEADER_FORMAT, self.seq_num, self.ack_num, self.flags, payload_len, 0
        )
        checksum = _checksum(header_zero + self.payload)
        header = struct.pack(
            HEADER_FORMAT, self.seq_num, self.ack_num, self.flags, payload_len, checksum
        )
        return header + self.payload

    @classmethod
    def unpack(cls, raw: bytes) -> "Packet":
        if len(raw) < HEADER_SIZE:
            raise ValueError(f"packet too short: {len(raw)} < {HEADER_SIZE}")
        seq, ack, flags, payload_len, checksum = struct.unpack(
            HEADER_FORMAT, raw[:HEADER_SIZE]
        )
        payload = raw[HEADER_SIZE : HEADER_SIZE + payload_len]
        if len(payload) != payload_len:
            raise ValueError(f"payload truncated: got {len(payload)}, header says {payload_len}")
        header_zero = struct.pack(HEADER_FORMAT, seq, ack, flags, payload_len, 0)
        if _checksum(header_zero + payload) != checksum:
            raise ValueError("checksum mismatch")
        return cls(seq, ack, flags, payload)

    @property
    def is_ack(self) -> bool:
        return bool(self.flags & FLAG_ACK)

    @property
    def is_fin(self) -> bool:
        return bool(self.flags & FLAG_FIN)
