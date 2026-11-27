#!/usr/bin/env python3
"""
Stream PRODUCER: turns bank.csv into a simulated real-time feed of transactions.

1. GENERATE (deterministic, seed=42) -> data/stream_chunks/chunk_NNN.csv
   * The campaign year is compressed: each calendar month = MONTH_SECONDS of
     stream time, so busy months (May!) become visible bursts in the stream.
   * Every record gets an event-time offset based on its month and day.
   * Records are cut into chunks of INTERVAL seconds of event time.
   * LATE DATA: a fraction of records is held back and delivered 2 chunks
     (10 s) or 8 chunks (40 s) after the chunk it belongs to: late AND out of order.
   * Rows inside each chunk are shuffled: out-of-order arrival.

2. REPLAY -> ~/bigdata/stream/landing/
   Every INTERVAL seconds the next chunk is written to the landing folder with
   real timestamps (event_time = stream start + offset). Files are written under a
   hidden temp name and renamed, because rename is atomic, so Spark never reads a half-written file.

Usage: python producer.py [--interval 5] [--month-seconds 10] [--late-fraction 0.04]
"""
import argparse
import csv
import datetime as dt
import glob
import json
import math
import os
import random
import time

from common import LANDING, DONE_MARKER, START_FILE, STREAM_ROOT, HERE

PROJECT = os.path.dirname(HERE)
SOURCE = os.path.join(PROJECT, "data", "raw", "bank.csv")
CHUNK_DIR = os.path.join(PROJECT, "data", "stream_chunks")
MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]


def generate(interval, month_seconds, late_fraction, seed):
    rng = random.Random(seed)
    with open(SOURCE, newline="") as f:
        reader = csv.DictReader(f)
        bank_cols = reader.fieldnames
        rows = list(reader)

    # event-time offset (seconds from stream start) from the record's month and day
    for i, r in enumerate(rows):
        m = MONTHS.index(r["month"])
        r["txn_id"] = f"T{i + 1:05d}"
        r["event_offset_s"] = round(m * month_seconds
                                    + (int(r["day"]) - 1) / 31 * month_seconds
                                    + rng.uniform(0, month_seconds / 31), 3)
        r["is_late"], r["late_by_s"] = 0, 0

    n_chunks = math.ceil(12 * month_seconds / interval)
    chunks = [[] for _ in range(n_chunks + 10)]
    late_ids = set(rng.sample(range(len(rows)), int(late_fraction * len(rows))))
    for i, r in enumerate(rows):
        k = int(r["event_offset_s"] // interval)
        if i in late_ids:
            delay = rng.choice([2, 8])            # delivered 10 s or 40 s late
            r["is_late"], r["late_by_s"] = 1, delay * interval
            k += delay
        chunks[k].append(r)
    while chunks and not chunks[-1]:
        chunks.pop()
    for c in chunks:
        rng.shuffle(c)                            # out-of-order inside each chunk

    os.makedirs(CHUNK_DIR, exist_ok=True)
    for old in glob.glob(os.path.join(CHUNK_DIR, "chunk_*.csv")):
        os.remove(old)
    header = ["txn_id", "event_offset_s", "is_late", "late_by_s"] + bank_cols
    manifest = []
    for k, c in enumerate(chunks):
        path = os.path.join(CHUNK_DIR, f"chunk_{k:03d}.csv")
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=header, extrasaction="ignore")
            w.writeheader()
            w.writerows(c)
        manifest.append({"chunk": k, "rows": len(c), "late_rows": sum(r["is_late"] for r in c)})
    summary = {"source_rows": len(rows), "chunks": len(chunks), "interval_s": interval,
               "month_seconds": month_seconds, "late_rows": len(late_ids),
               "late_10s": sum(1 for r in rows if r["late_by_s"] == 2 * interval),
               "late_40s": sum(1 for r in rows if r["late_by_s"] == 8 * interval),
               "per_chunk": manifest}
    with open(os.path.join(CHUNK_DIR, "manifest.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print(f"Generated {len(chunks)} chunks from {len(rows)} rows "
          f"({len(late_ids)} late: {summary['late_10s']} by 10 s, {summary['late_40s']} by 40 s)", flush=True)
    return header, len(chunks)


def replay(header, n_chunks, interval, month_seconds):
    os.makedirs(LANDING, exist_ok=True)
    # Align the start to a multiple of 10 s so 10-second windows line up with simulated months
    start = math.ceil(time.time() / 10) * 10 + 10
    with open(START_FILE, "w") as f:
        f.write(str(start))
    print(f"Stream starts at {dt.datetime.fromtimestamp(start):%H:%M:%S}", flush=True)

    out_header = ["txn_id", "event_time"] + header[2:]
    for k in range(n_chunks):
        deliver_at = start + (k + 1) * interval     # a chunk arrives when its time slice has passed
        time.sleep(max(0.0, deliver_at - time.time()))
        with open(os.path.join(CHUNK_DIR, f"chunk_{k:03d}.csv"), newline="") as f:
            rows = list(csv.DictReader(f))
        tmp = os.path.join(LANDING, f".chunk_{k:03d}.tmp")
        with open(tmp, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(out_header)
            for r in rows:
                et = dt.datetime.fromtimestamp(start + float(r["event_offset_s"]))
                w.writerow([r["txn_id"], et.isoformat(timespec="milliseconds")] + [r[c] for c in header[2:]])
        os.rename(tmp, os.path.join(LANDING, f"chunk_{k:03d}.csv"))
        late = sum(int(r["is_late"]) for r in rows)
        t = k * interval
        sim_month = MONTHS[int(t // month_seconds)] if t < 12 * month_seconds else "(late tail)"
        print(f"{dt.datetime.now():%H:%M:%S}  sent chunk {k:03d}  rows={len(rows):4d}  "
              f"late={late:3d}  simulated month={sim_month}", flush=True)
    open(DONE_MARKER, "w").close()
    print("Producer finished: _DONE marker written", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=int, default=5, help="seconds between chunk files")
    ap.add_argument("--month-seconds", type=int, default=10, help="stream seconds per calendar month")
    ap.add_argument("--late-fraction", type=float, default=0.04)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--generate-only", action="store_true")
    a = ap.parse_args()
    os.makedirs(STREAM_ROOT, exist_ok=True)
    hdr, n = generate(a.interval, a.month_seconds, a.late_fraction, a.seed)
    if not a.generate_only:
        replay(hdr, n, a.interval, a.month_seconds)
