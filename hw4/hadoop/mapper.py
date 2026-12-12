#!/usr/bin/env python3
import sys

from events import parse_event


def map_events(source, output, counters):
    for line in source:
        try:
            kind, cents = parse_event(line)
        except (ValueError, OverflowError):
            counters.write("reporter:counter:HW4,BadRows,1\n")
            continue

        output.write(f"{kind}\t1\t{cents}\n")


if __name__ == "__main__":
    map_events(sys.stdin, sys.stdout, sys.stderr)
