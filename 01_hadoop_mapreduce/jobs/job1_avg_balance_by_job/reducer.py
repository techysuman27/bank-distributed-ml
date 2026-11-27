#!/usr/bin/env python3
"""
JOB 1 - REDUCER: average account balance for each job type.

Between map and reduce, Hadoop runs the SHUFFLE & SORT phase: it collects
all mapper outputs and sorts them by key, so every line for "admin." arrives
together, then all lines for "blue-collar", and so on.

The reducer therefore only needs to watch for the key to change:
    same key     -> keep adding to the running total
    key changes  -> print the finished group, start a new one
"""
import sys

current_job, total, count = None, 0, 0

def emit(job, total, count):
    print(f"{job}\t{count}\t{total / count:.2f}")

for line in sys.stdin:
    job, balance = line.strip().split("\t")
    if job != current_job:
        if current_job is not None:
            emit(current_job, total, count)
        current_job, total, count = job, 0, 0
    total += int(balance)
    count += 1

if current_job is not None:         # don't forget the last group
    emit(current_job, total, count)
