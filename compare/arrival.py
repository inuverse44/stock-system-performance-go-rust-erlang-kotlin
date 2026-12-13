import csv
import sys
from collections import Counter

counts = Counter()
total = 0
with open(sys.argv[1]) as f:
    for row in csv.DictReader(f, delimiter="\t"):
        total += 1
        counts[row["arrival_time"][:19]] += 1
vals = sorted(counts.values())
print("events", total, "distinct_seconds", len(counts))
print("max_per_sec", vals[-1], "p99_per_sec", vals[int(len(vals) * 0.99)], "median_per_sec", vals[len(vals) // 2])
print("avg_per_day_sec", round(total / 86400, 2))
print("seconds_ge_5000", sum(1 for v in vals if v >= 5000), "events_in_them", sum(v for v in vals if v >= 5000))
