"""Generate a deterministic test file of a given size.

The payload is byte i = (i & 0xFF), so corruption is easy to spot by eye and
the file is reproducible across machines.

Usage:
    python tools/make_testfile.py <output_path> <size_bytes>
"""

import sys
from pathlib import Path


def main() -> None:
    if len(sys.argv) != 3:
        print("usage: python make_testfile.py <output_path> <size_bytes>", file=sys.stderr)
        sys.exit(1)

    out = Path(sys.argv[1])
    size = int(sys.argv[2])
    out.parent.mkdir(parents=True, exist_ok=True)

    chunk_size = 4096
    with out.open("wb") as f:
        written = 0
        while written < size:
            n = min(chunk_size, size - written)
            f.write(bytes((written + i) & 0xFF for i in range(n)))
            written += n
    print(f"[make_testfile] wrote {size} bytes to {out}")


if __name__ == "__main__":
    main()
