"""Tiny tab-separated structured logger.

A single function: log(event, **fields). Writes one line per call to stderr,
with a process-relative millisecond timestamp. No dependencies on logging
frameworks — fits the learning-project ethos.

Output looks like:
       0ms   SEND       seq=0   len=1024   fin=False   attempt=1
     503ms   TIMEOUT    seq=0   attempt=1   rto=0.5
     503ms   RETRANSMIT seq=0   attempt=2

The aligned columns are intentional — easy to scan when retransmissions kick in
during step 4's loss simulation.
"""

import sys
import time

_START = time.monotonic()


def log(event: str, **fields) -> None:
    elapsed_ms = int((time.monotonic() - _START) * 1000)
    parts = [f"{elapsed_ms:>6}ms", f"{event:<11}"]
    for k, v in fields.items():
        parts.append(f"{k}={v}")
    print("\t".join(parts), file=sys.stderr, flush=True)
