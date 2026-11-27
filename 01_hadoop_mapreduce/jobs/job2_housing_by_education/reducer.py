#!/usr/bin/env python3
"""
JOB 2 - REDUCER: sums the 1s for each education|housing key.

Output:  education <TAB> housing_loan <TAB> clients
"""
import sys

current_key, count = None, 0

def emit(key, count):
    education, housing = key.split("|")
    print(f"{education}\t{housing}\t{count}")

for line in sys.stdin:
    key, one = line.strip().split("\t")
    if key != current_key:
        if current_key is not None:
            emit(current_key, count)
        current_key, count = key, 0
    count += int(one)

if current_key is not None:
    emit(current_key, count)
