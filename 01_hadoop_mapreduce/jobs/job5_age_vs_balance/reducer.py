#!/usr/bin/env python3
"""
JOB 5 - REDUCER: per age band -> clients, mean, median, min, max balance,
and % of clients with a negative balance (overdrawn).

The MEDIAN needs all values of the group, so we buffer them in a list.
That's fine here (one band at a time); with billions of rows you'd use
an approximate median instead.

Output: band <TAB> clients <TAB> mean <TAB> median <TAB> min <TAB> max <TAB> pct_negative
"""
import sys
from statistics import median

current, values = None, []

def emit():
    n = len(values)
    neg = sum(1 for v in values if v < 0)
    print(f"{current}\t{n}\t{sum(values) / n:.0f}\t{median(values):.0f}"
          f"\t{min(values)}\t{max(values)}\t{100 * neg / n:.1f}")

for line in sys.stdin:
    band, balance = line.strip().split("\t")
    if band != current:
        if current is not None:
            emit()
        current, values = band, []
    values.append(int(balance))

if current is not None:
    emit()
