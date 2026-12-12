#!/usr/bin/env python3
import argparse
import json
import re
from pathlib import Path

COUNTERS = (
    "Map output records",
    "Reduce input records",
    "Combine input records",
    "Combine output records",
    "BadRows",
)


def read_result(path):
    result = {}
    for line in Path(path).read_text().splitlines():
        kind, count, cents = line.split("\t")
        if kind in result:
            raise ValueError(f"duplicate output key: {kind}")

        result[kind] = {"count": int(count), "cents": int(cents)}

    return result


def extract_counters(log):
    result = {name: 0 for name in COUNTERS}
    for line in log.splitlines():
        match = re.fullmatch(r"\s*(.+?)=(\d+)\s*", line)
        if match and match[1] in result:
            result[match[1]] = int(match[2])

    return result


def verify(manifest, result, counters, combined):
    if result != manifest["totals"]:
        raise ValueError("MapReduce output differs from independent generator totals")
    if counters["Map output records"] != manifest["valid_rows"]:
        raise ValueError("Map output records does not match manifest")
    if counters["BadRows"] != manifest["bad_rows"]:
        raise ValueError("BadRows does not match manifest")

    if combined:
        if not 0 < counters["Reduce input records"] < counters["Map output records"]:
            raise ValueError("combiner did not reduce shuffled record count")
        if (
            counters["Combine input records"] < counters["Combine output records"]
            or not counters["Combine output records"]
        ):
            raise ValueError("missing or inconsistent combiner counters")
    elif counters["Reduce input records"] != counters["Map output records"]:
        raise ValueError("without combiner all mapped records must reach reducer")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--result", required=True)
    parser.add_argument("--log", required=True)
    parser.add_argument("--summary", required=True)
    parser.add_argument("--combiner", action="store_true")
    args = parser.parse_args()

    manifest = json.loads(Path(args.manifest).read_text())
    counters = extract_counters(Path(args.log).read_text())
    verify(manifest, read_result(args.result), counters, args.combiner)
    summary = {
        "verified": True,
        "combiner": args.combiner,
        "counters": counters,
        "rows": manifest["rows"],
        "valid_rows": manifest["valid_rows"],
        "bad_rows": manifest["bad_rows"],
    }
    Path(args.summary).write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
