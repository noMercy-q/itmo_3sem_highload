#!/usr/bin/env python3
import argparse
import hashlib
import json
import sys
from pathlib import Path

from events import TYPES

VERSION = 1


def make_event(index):
    if index % 10007 == 0:
        return b"broken,row\n", None, None

    bucket = (index * 37) % 100
    kind = TYPES[
        0 if bucket < 50 else 1 if bucket < 75 else 2 if bucket < 90 else 3 if bucket < 98 else 4
    ]
    cents = 0 if kind in TYPES[:2] else ((index * 7919) % 100000) + 1
    line = (
        f"{index:012d},{index % 100000 + 1},{kind},"
        f"2026-01-{index % 28 + 1:02d}T12:00:00Z,{cents // 100}.{cents % 100:02d}\n"
    )
    return line.encode("ascii"), kind, cents


def generate(target_bytes, stream):
    manifest = {
        "generator_version": VERSION,
        "target_bytes": target_bytes,
        "bytes": 0,
        "rows": 0,
        "bad_rows": 0,
        "totals": {kind: {"count": 0, "cents": 0} for kind in TYPES},
    }
    digest = hashlib.sha256()

    while manifest["bytes"] < target_bytes:
        index = manifest["rows"] + 1
        line, kind, cents = make_event(index)
        stream.write(line)
        digest.update(line)
        manifest["bytes"] += len(line)
        manifest["rows"] = index

        if kind is None:
            manifest["bad_rows"] += 1
        else:
            manifest["totals"][kind]["count"] += 1
            manifest["totals"][kind]["cents"] += cents

    stream.flush()
    manifest["sha256"] = digest.hexdigest()
    manifest["valid_rows"] = manifest["rows"] - manifest["bad_rows"]
    return manifest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bytes", type=int, default=210 * 1024 * 1024)
    parser.add_argument("--manifest", required=True)
    args = parser.parse_args()

    if args.bytes < 1:
        parser.error("--bytes must be positive")

    manifest = generate(args.bytes, sys.stdout.buffer)
    path = Path(args.manifest)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)


if __name__ == "__main__":
    main()
