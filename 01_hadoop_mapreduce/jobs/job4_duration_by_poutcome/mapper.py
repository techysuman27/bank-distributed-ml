#!/usr/bin/env python3
"""
JOB 4 - MAPPER: average contact duration (seconds) per previous-campaign
outcome (poutcome = success / failure / other / unknown).

        poutcome <TAB> duration
"""
import sys

for line in sys.stdin:
    fields = line.strip().split(",")
    if fields[0] == "age":
        continue
    poutcome, duration = fields[15], fields[11]
    print(f"{poutcome}\t{duration}")
