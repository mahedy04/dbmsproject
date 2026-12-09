# Isolation Levels in Ticket Booking: concurrency benchmark

**Research question.** How do READ COMMITTED, REPEATABLE READ and SERIALIZABLE trade off
correctness against throughput as concurrency rises?

## Files

| File | What it is |
|---|---|
| `schema.sql` | Booking schema: `seats` (with a `version` column) and `bookings` (no UNIQUE key, so double bookings can be counted) |
| `loadgen.py` | Multi-threaded load generator: 10 to 500 concurrent clients, one PostgreSQL connection each |
| `analyze.py` | Averages repeats into `summary.csv` / `summary.json` |
| `results.csv` | Raw results, one row per run |
| `summary.csv` | Mean of the repeats for each configuration |

## Method

* **Workload (flash sale).** 1,000 seats go on sale at once. Every client repeatedly picks a free
  seat from a shared seat map and tries to book it until all seats are sold. 70% of requests are
  for one seat and 30% for a pair, locked in random order (group bookings make deadlocks possible).
  Each booking transaction includes 2 ms of simulated application work (payment check).
* **Variants.**
  * `naive`: plain `SELECT status`, then `INSERT` booking + `UPDATE` seat (check-then-act).
  * `rowlock`: `SELECT … FOR UPDATE` on each seat, then `INSERT` + `UPDATE` (pessimistic).
  * `optimistic`: read `status, version`, then `UPDATE … WHERE version = :read_version`;
    0 rows updated means a conflict and the request is retried.
* **Isolation levels.** READ COMMITTED (RC), REPEATABLE READ (RR), SERIALIZABLE (SER).
* **Concurrency.** 10, 25, 50, 100, 250, 500 clients. 3 repeats of each of the 54 configurations.
* **Retries.** Serialization failures (SQLSTATE 40001), deadlocks (40P01) and optimistic
  conflicts are retried with jittered exponential backoff, up to 10 attempts per request.
* **Measures.**
  * Double bookings = `count(*) − count(DISTINCT seat_id)` in `bookings` after the run
  * Aborts (serialization failures + deadlocks), deadlocks, optimistic conflicts, retries,
    requests that gave up after 10 attempts
  * Throughput = seats sold per second; latency p50/p95/p99 per booking request (including retries)

## Environment

PostgreSQL 16.15 and the load generator on the same 2-vCPU, 7 GB Linux machine.
`max_connections = 600`, `deadlock_timeout = 100ms`, and `fsync`/`synchronous_commit` off so
that results measure concurrency control rather than disk speed. Absolute numbers depend on
hardware; compare configurations with each other, not with production systems.

## Run it

```bash
pip install "psycopg[binary]"
# PostgreSQL reachable as: host=localhost user=postgres dbname=postgres  (edit DSN in loadgen.py)
python loadgen.py --clients 10 25 50 100 250 500 --repeats 3 --out results.csv
python analyze.py
```
