#!/usr/bin/env python3
"""
JOB 4 - REDUCER: count, average, min and max duration per poutcome.

Note: we can only compute an AVERAGE in the reducer, not in a "combiner"
(a mini-reducer on each mapper), because avg(avg(a), avg(b)) != avg(a+b).
To use a combiner you would pass (sum, count) pairs instead.

Output: poutcome <TAB> clients <TAB> avg_sec <TAB> min_sec <TAB> max_sec
"""
import sys

current, total, count, lo, hi = None, 0, 0, None, None

def emit():
    print(f"{current}\t{count}\t{total / count:.1f}\t{lo}\t{hi}")

for line in sys.stdin:
    key, duration = line.strip().split("\t")
    d = int(duration)
    if key != current:
        if current is not None:
            emit()
        current, total, count, lo, hi = key, 0, 0, d, d
    total += d
    count += 1
    lo, hi = min(lo, d), max(hi, d)

if current is not None:
    emit()
