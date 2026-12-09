#!/usr/bin/env python3
"""Hadoop Streaming Mapper: Count US Accidents by Severity."""

import csv
import sys


def main():
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            row = next(csv.reader([line]))
        except csv.Error:
            sys.stderr.write("reporter:counter:USAccidents,CsvParseErrors,1\n")
            continue

        if len(row) < 3:
            sys.stderr.write("reporter:counter:USAccidents,ShortRows,1\n")
            continue

        # Skip CSV header row across any map split
        if row[0] == "ID" and row[2] == "Severity":
            continue

        severity = row[2].strip()
        if severity in ("1", "2", "3", "4"):
            print(f"Severity_{severity}\t1")
        else:
            sys.stderr.write("reporter:counter:USAccidents,InvalidSeverity,1\n")


if __name__ == "__main__":
    main()
