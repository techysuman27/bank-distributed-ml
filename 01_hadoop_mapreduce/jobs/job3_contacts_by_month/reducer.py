#!/usr/bin/env python3
"""
JOB 3 - REDUCER: per month -> total contacted, subscribed (yes), not (no),
and the success rate = yes / total.

Output: month <TAB> contacted <TAB> yes <TAB> no <TAB> success_rate_%
"""
import sys

current, yes, no = None, 0, 0

def emit(key, yes, no):
    month = key.split("_")[1]
    total = yes + no
    print(f"{month}\t{total}\t{yes}\t{no}\t{100 * yes / total:.2f}")

for line in sys.stdin:
    key, y = line.strip().split("\t")
    if key != current:
        if current is not None:
            emit(current, yes, no)
        current, yes, no = key, 0, 0
    if y == "yes":
        yes += 1
    else:
        no += 1

if current is not None:
    emit(current, yes, no)
