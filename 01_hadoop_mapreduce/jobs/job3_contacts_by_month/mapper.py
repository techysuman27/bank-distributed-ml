#!/usr/bin/env python3
"""
JOB 3 - MAPPER: clients contacted per month and their subscription status (y).

Trick: Hadoop sorts keys as TEXT, so "apr" < "aug" < "dec"... (alphabetical,
not calendar order). We prefix the month number ("05_may") so the sort
puts months in calendar order for free.

        05_may <TAB> yes
"""
import sys

MONTH_NUM = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun",
     "jul", "aug", "sep", "oct", "nov", "dec"], start=1)}

for line in sys.stdin:
    fields = line.strip().split(",")
    if fields[0] == "age":
        continue
    month, y = fields[10], fields[16]
    print(f"{MONTH_NUM[month]:02d}_{month}\t{y}")
