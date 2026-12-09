"""Average results.csv over repeats and write summary.csv + summary.json (used by the website)."""
import csv, json, statistics
from collections import defaultdict

NUM = ["elapsed_s", "seats_sold", "double_bookings", "throughput_seats_s", "throughput_tx_s",
       "lat_p50_ms", "lat_p95_ms", "lat_p99_ms", "requests", "booked_requests", "taken",
       "aborts", "deadlocks", "serialization", "optimistic_conflicts", "retries", "gave_up", "commits"]

groups = defaultdict(list)
with open("results.csv") as f:
    for r in csv.DictReader(f):
        groups[(r["level"], r["variant"], int(r["clients"]))].append(r)

rows = []
for (lv, var, n), rs in sorted(groups.items(), key=lambda k: (k[0][1], k[0][0], k[0][2])):
    out = dict(level=lv, variant=var, clients=n, runs=len(rs))
    for k in NUM:
        vals = [float(r[k]) for r in rs]
        out[k] = round(statistics.mean(vals), 1)
        if k in ("throughput_seats_s", "lat_p95_ms", "double_bookings"):
            out[k + "_sd"] = round(statistics.stdev(vals), 1) if len(vals) > 1 else 0
    rows.append(out)

with open("summary.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
json.dump(rows, open("summary.json", "w"), separators=(",", ":"))
print(f"{len(rows)} configurations summarised")
