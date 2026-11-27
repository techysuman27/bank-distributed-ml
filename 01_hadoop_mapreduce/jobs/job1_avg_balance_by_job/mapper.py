#!/usr/bin/env python3
"""
JOB 1 - MAPPER: average account balance for each job type.

The mapper sees ONE LINE at a time (Hadoop gives each mapper a slice of the
file called an "input split"). For every client it emits a key/value pair:

        job <TAB> balance          e.g.  "management\t1350"

It does no maths. It only says "this balance belongs to this job group".
"""
import sys

for line in sys.stdin:
    fields = line.strip().split(",")
    if fields[0] == "age":          # skip the CSV header row
        continue
    job, balance = fields[1], fields[5]
    print(f"{job}\t{balance}")
