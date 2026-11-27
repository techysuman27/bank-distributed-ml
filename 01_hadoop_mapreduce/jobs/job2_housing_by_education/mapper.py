#!/usr/bin/env python3
"""
JOB 2 - MAPPER: number of clients with / without a housing loan per education.

This is the classic "word count" pattern: emit a 1 for every occurrence of a
key, and let the reducer add them up. The key is a COMPOSITE of two fields:

        education|housing <TAB> 1      e.g.  "tertiary|yes\t1"
"""
import sys

for line in sys.stdin:
    fields = line.strip().split(",")
    if fields[0] == "age":
        continue
    education, housing = fields[3], fields[6]
    print(f"{education}|{housing}\t1")
