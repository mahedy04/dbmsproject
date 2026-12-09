"""
Multi-threaded load generator: concurrent ticket booking on PostgreSQL.

Each run is a "flash sale": SEATS seats go on sale at once and N client
threads (one connection each) race to buy them until every seat is sold.
70% of requests are for one seat, 30% for a pair of seats picked in random
order (group bookings, which is what makes deadlocks possible).

Variants
  naive       check status with a plain SELECT, then INSERT booking + UPDATE seat
  rowlock     SELECT ... FOR UPDATE on each seat, then INSERT + UPDATE
  optimistic  read status + version, then UPDATE ... WHERE version = <read version>;
              0 rows updated = conflict, transaction is retried

Isolation levels: READ COMMITTED, REPEATABLE READ, SERIALIZABLE.
Serialization failures (40001) and deadlocks (40P01) are retried with
exponential backoff, up to MAX_TRIES attempts per request.

Usage:
  python loadgen.py --clients 10 25 50 100 250 500 --repeats 3 --out results.csv
"""
import argparse, csv, random, threading, time, statistics
import psycopg
from psycopg import errors

DSN = "host=localhost user=postgres dbname=postgres"
LEVELS = {"RC": "READ COMMITTED", "RR": "REPEATABLE READ", "SER": "SERIALIZABLE"}
VARIANTS = ["naive", "rowlock", "optimistic"]
MAX_TRIES = 10
PAIR_SHARE = 0.30
WORK_MS = 2.0          # simulated application work (payment check) inside the transaction


class Taken(Exception):
    """A requested seat was already booked: a correct, final rejection."""


class Conflict(Exception):
    """Optimistic version check failed: retry the request."""


def reset(conn, seats):
    with conn.cursor() as cur:
        cur.execute("TRUNCATE bookings RESTART IDENTITY")
        cur.execute("DELETE FROM seats")
        cur.execute("INSERT INTO seats (seat_id) SELECT g FROM generate_series(1, %s) g", (seats,))
    with conn.cursor() as cur:
        cur.execute("VACUUM ANALYZE seats")


def attempt(cur, variant, seats, cid):
    """One transaction body. Raises Taken / Conflict / psycopg errors."""
    if variant == "naive":
        for s in seats:
            cur.execute("SELECT status FROM seats WHERE seat_id = %s", (s,))
            if cur.fetchone()[0] != "available":
                raise Taken
        time.sleep(WORK_MS / 1000)
        for s in seats:
            cur.execute("INSERT INTO bookings (seat_id, client_id) VALUES (%s, %s)", (s, cid))
            cur.execute("UPDATE seats SET status = 'booked', user_id = %s WHERE seat_id = %s", (cid, s))

    elif variant == "rowlock":
        for s in seats:  # locks taken in request order (unsorted) -> deadlocks are possible
            cur.execute("SELECT status FROM seats WHERE seat_id = %s FOR UPDATE", (s,))
            if cur.fetchone()[0] != "available":
                raise Taken
        time.sleep(WORK_MS / 1000)
        for s in seats:
            cur.execute("INSERT INTO bookings (seat_id, client_id) VALUES (%s, %s)", (s, cid))
            cur.execute("UPDATE seats SET status = 'booked', user_id = %s WHERE seat_id = %s", (cid, s))

    else:  # optimistic
        versions = []
        for s in seats:
            cur.execute("SELECT status, version FROM seats WHERE seat_id = %s", (s,))
            st, v = cur.fetchone()
            if st != "available":
                raise Taken
            versions.append(v)
        time.sleep(WORK_MS / 1000)
        for s, v in zip(seats, versions):
            cur.execute("UPDATE seats SET status = 'booked', user_id = %s, version = version + 1 "
                        "WHERE seat_id = %s AND version = %s", (cid, s, v))
            if cur.rowcount == 0:
                raise Conflict
            cur.execute("INSERT INTO bookings (seat_id, client_id) VALUES (%s, %s)", (s, cid))


def run_once(level, variant, clients, seats, timeout=60.0, seed=None):
    rnd_master = random.Random(seed)
    admin = psycopg.connect(DSN, autocommit=True)
    reset(admin, seats)

    avail = list(range(1, seats + 1))          # the live seat map every client sees
    avail_set = set(avail)
    lock = threading.Lock()
    stats = dict(requests=0, booked_requests=0, taken=0, aborts=0, deadlocks=0,
                 serialization=0, optimistic_conflicts=0, retries=0, gave_up=0, commits=0)
    lat = []
    conns = [psycopg.connect(DSN) for _ in range(clients)]
    for c in conns:
        c.execute(f"SET default_transaction_isolation = '{LEVELS[level].lower()}'")
        c.commit()
    start_gate = threading.Barrier(clients + 1)
    stop = threading.Event()

    def pick(rnd):
        with lock:
            if not avail:
                return None
            n = 2 if (rnd.random() < PAIR_SHARE and len(avail) >= 2) else 1
            return rnd.sample(avail, n)

    def mark_sold(ss):
        with lock:
            for s in ss:
                if s in avail_set:
                    avail_set.discard(s)
                    avail.remove(s)
            if not avail:
                stop.set()

    def worker(i):
        conn = conns[i]
        rnd = random.Random(rnd_master.random())
        local = dict.fromkeys(stats, 0)
        my_lat = []
        start_gate.wait()
        while not stop.is_set():
            req = pick(rnd)
            if req is None:
                break
            local["requests"] += 1
            t0 = time.perf_counter()
            for tries in range(MAX_TRIES):
                try:
                    with conn.cursor() as cur:
                        attempt(cur, variant, req, i)
                    conn.commit()
                    local["commits"] += 1
                    local["booked_requests"] += 1
                    mark_sold(req)
                    break
                except Taken:
                    conn.rollback()
                    local["taken"] += 1
                    # refresh the seat map for the seats we just learned are sold
                    with conn.cursor() as cur:
                        cur.execute("SELECT seat_id FROM seats WHERE seat_id = ANY(%s) AND status = 'booked'", (req,))
                        sold = [r[0] for r in cur.fetchall()]
                    conn.commit()
                    mark_sold(sold)
                    break
                except Conflict:
                    conn.rollback()
                    local["optimistic_conflicts"] += 1
                except errors.DeadlockDetected:
                    conn.rollback()
                    local["deadlocks"] += 1
                    local["aborts"] += 1
                except errors.SerializationFailure:
                    conn.rollback()
                    local["serialization"] += 1
                    local["aborts"] += 1
                if tries + 1 < MAX_TRIES:
                    local["retries"] += 1
                    time.sleep(min(0.05, 0.001 * 2 ** tries) * rnd.random())
            else:
                local["gave_up"] += 1
            my_lat.append((time.perf_counter() - t0) * 1000)
        with lock:
            for k, v in local.items():
                stats[k] += v
            lat.extend(my_lat)

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(clients)]
    for t in threads:
        t.start()
    start_gate.wait()
    t_start = time.perf_counter()
    stop.wait(timeout)
    stop.set()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t_start
    for c in conns:
        c.close()

    with admin.cursor() as cur:
        cur.execute("SELECT count(*), count(DISTINCT seat_id) FROM bookings")
        rows, distinct = cur.fetchone()
    admin.close()
    lat.sort()
    q = lambda p: lat[min(len(lat) - 1, int(p * len(lat)))] if lat else 0
    return dict(level=level, variant=variant, clients=clients, seats=seats,
                elapsed_s=round(elapsed, 3), seats_sold=distinct,
                double_bookings=rows - distinct,
                throughput_seats_s=round(distinct / elapsed, 1),
                throughput_tx_s=round((stats["commits"] + stats["taken"]) / elapsed, 1),
                lat_p50_ms=round(q(.50), 2), lat_p95_ms=round(q(.95), 2), lat_p99_ms=round(q(.99), 2),
                **stats)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--levels", nargs="+", default=list(LEVELS))
    ap.add_argument("--variants", nargs="+", default=VARIANTS)
    ap.add_argument("--clients", nargs="+", type=int, default=[10, 25, 50, 100, 250, 500])
    ap.add_argument("--seats", type=int, default=1000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--out", default="results.csv")
    a = ap.parse_args()

    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute(open(__file__.replace("loadgen.py", "schema.sql")).read())

    writer = None
    with open(a.out, "w", newline="") as f:
        for rep in range(a.repeats):
            for n in a.clients:
                for lv in a.levels:
                    for var in a.variants:
                        r = run_once(lv, var, n, a.seats, seed=rep * 1000 + n)
                        r["repeat"] = rep + 1
                        if writer is None:
                            writer = csv.DictWriter(f, fieldnames=list(r))
                            writer.writeheader()
                        writer.writerow(r)
                        f.flush()
                        print(f"rep{rep+1} {n:>3} {lv:<3} {var:<10} sold={r['seats_sold']} "
                              f"dbl={r['double_bookings']:>3} aborts={r['aborts']:>4} dl={r['deadlocks']:>3} "
                              f"occ={r['optimistic_conflicts']:>4} gave_up={r['gave_up']:>3} "
                              f"{r['throughput_seats_s']:>7} seats/s p95={r['lat_p95_ms']}ms", flush=True)


if __name__ == "__main__":
    main()
