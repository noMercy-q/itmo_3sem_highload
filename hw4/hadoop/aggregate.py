#!/usr/bin/env python3
import sys


def aggregate(source, output):
    previous = None
    count = cents = 0

    for line in source:
        kind, row_count, row_cents = line.rstrip("\n").split("\t")

        if previous is not None and kind != previous:
            output.write(f"{previous}\t{count}\t{cents}\n")
            count = cents = 0

        previous = kind
        count += int(row_count)
        cents += int(row_cents)

    if previous is not None:
        output.write(f"{previous}\t{count}\t{cents}\n")


if __name__ == "__main__":
    aggregate(sys.stdin, sys.stdout)
