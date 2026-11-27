#!/usr/bin/env python3
"""
JOB 5 - MAPPER: relationship between age and balance.

We summarise by AGE BAND (decades) so the pattern is easy to read:
        "30-39" <TAB> balance

Bands are zero-padded ("18-29" sorts before "30-39") so output is in order.
"""
import sys

def age_band(age):
    if age < 30:
        return "18-29"
    if age >= 60:
        return "60+"
    lo = age // 10 * 10
    return f"{lo}-{lo + 9}"

for line in sys.stdin:
    fields = line.strip().split(",")
    if fields[0] == "age":
        continue
    print(f"{age_band(int(fields[0]))}\t{fields[5]}")
