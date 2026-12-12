#!/usr/bin/env python3
import argparse
import json
import re
from pathlib import Path


def fsck_stats(text):
    patterns = {
        "under_replicated": r"Under[- ]replicated blocks:\s*(\d+)",
        "missing": r"Missing blocks:\s*(\d+)",
        "corrupt": r"Corrupt blocks:\s*(\d+)",
        "blocks": r"Total blocks \(validated\):\s*(\d+)",
    }
    result = {}

    for name, pattern in patterns.items():
        match = re.search(pattern, text, re.IGNORECASE)
        if match is None:
            raise ValueError(f"fsck field missing: {name}")

        result[name] = int(match[1])

    result["healthy"] = bool(re.search(r"Status:\s*HEALTHY", text))
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("file")
    parser.add_argument("--under", choices=("zero", "positive"), required=True)
    args = parser.parse_args()

    stats = fsck_stats(Path(args.file).read_text())
    assert stats["blocks"] >= 7 and stats["missing"] == 0 and stats["corrupt"] == 0, stats
    assert stats["healthy"], stats
    assert (
        stats["under_replicated"] == 0
        if args.under == "zero"
        else stats["under_replicated"] > 0
    ), stats
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
