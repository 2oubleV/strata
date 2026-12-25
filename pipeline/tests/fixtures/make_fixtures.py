"""Cut small, deterministic fixtures out of real GH Archive hour files.

The fixtures committed next to this script are real lines, unmodified, taken
from three files that cover the three payload generations (see
``strata.schema``). They are public GitHub events redistributed by GH Archive.

Usage (only needed to regenerate them)::

    python make_fixtures.py <hour-file.json.gz> <output.json.gz> [per_type]

Selection rule, in file order: lines are grouped by ``(type, payload.action,
pull_request.merged)`` so that every pull request outcome is represented. A
group keeps its first ``SMALL_PER_GROUP`` lines of at most ``SMALL_LINE_BYTES``
bytes, or else its first ``BIG_PER_GROUP`` lines of at most ``BIG_LINE_BYTES``
(pull request payloads of 2025 are 15 to 30 KB each). A type never exceeds
``per_type`` lines. Output is gzip with a zero mtime, so the same input always
gives the same bytes. A truncated gzip (the first megabytes of a file, fetched
with an HTTP range request) is accepted.

Lines whose text contains the character U+2014 are skipped: this repository
bans that character everywhere, compressed samples included.
"""

from __future__ import annotations

import gzip
import json
import sys
import zlib
from collections import defaultdict
from pathlib import Path

SMALL_LINE_BYTES = 4500
SMALL_PER_GROUP = 6
BIG_LINE_BYTES = 40_000
BIG_PER_GROUP = 2
BANNED = "\u2014".encode()


def read_lines(path: Path) -> list[bytes]:
    """Decompress ``path``, tolerating a truncated stream, and drop a partial tail."""
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    data = decompressor.decompress(path.read_bytes())
    lines = data.split(b"\n")
    return [line for line in lines[:-1] if line]


def select(lines: list[bytes], per_type: int) -> list[bytes]:
    small: dict[tuple, int] = defaultdict(int)
    big: dict[tuple, int] = defaultdict(int)
    per_type_taken: dict[str, int] = defaultdict(int)
    out: list[bytes] = []
    for line in lines:
        if BANNED in line:
            continue
        event = json.loads(line)
        event_type = event["type"]
        payload = event.get("payload") or {}
        group = (
            event_type,
            payload.get("action"),
            (payload.get("pull_request") or {}).get("merged"),
        )
        if per_type_taken[event_type] >= per_type:
            continue
        if len(line) <= SMALL_LINE_BYTES and small[group] < SMALL_PER_GROUP:
            small[group] += 1
        elif (
            SMALL_LINE_BYTES < len(line) <= BIG_LINE_BYTES
            and small[group] == 0
            and big[group] < BIG_PER_GROUP
        ):
            big[group] += 1
        else:
            continue
        per_type_taken[event_type] += 1
        out.append(line)
    return out


def main() -> int:
    source, target = Path(sys.argv[1]), Path(sys.argv[2])
    per_type = int(sys.argv[3]) if len(sys.argv) > 3 else 20
    selected = select(read_lines(source), per_type)
    with target.open("wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as out:
        for line in selected:
            out.write(line + b"\n")
    print(f"{target.name}: {len(selected)} lines, {target.stat().st_size} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
