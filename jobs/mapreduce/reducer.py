#!/usr/bin/env python3
"""Hadoop Streaming Reducer (also safe as Combiner): Sum counts by key."""

import sys


def main():
    current_key = None
    current_count = 0

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue

        parts = line.split("\t", 1)
        if len(parts) != 2:
            continue

        key, val_str = parts
        try:
            count = int(val_str)
        except ValueError:
            continue

        if key == current_key:
            current_count += count
        else:
            if current_key is not None:
                print(f"{current_key}\t{current_count}")
            current_key = key
            current_count = count

    if current_key is not None:
        print(f"{current_key}\t{current_count}")


if __name__ == "__main__":
    main()
