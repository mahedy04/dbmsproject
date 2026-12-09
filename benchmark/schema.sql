-- Ticket booking schema used by the concurrency benchmark (PostgreSQL 16)
DROP TABLE IF EXISTS bookings;
DROP TABLE IF EXISTS seats;

CREATE TABLE seats (
    seat_id  INTEGER PRIMARY KEY,
    show_id  INTEGER NOT NULL DEFAULT 1,
    status   TEXT    NOT NULL DEFAULT 'available'
             CHECK (status IN ('available', 'booked')),
    user_id  INTEGER,
    version  INTEGER NOT NULL DEFAULT 0          -- used by the optimistic variant
);

-- Deliberately NO unique constraint on seat_id, so the benchmark can
-- count double bookings instead of having the database hide them.
CREATE TABLE bookings (
    booking_id BIGSERIAL PRIMARY KEY,
    seat_id    INTEGER NOT NULL REFERENCES seats (seat_id),
    client_id  INTEGER NOT NULL,
    booked_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX bookings_seat_idx ON bookings (seat_id);
