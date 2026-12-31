CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE SCHEMA IF NOT EXISTS sandbox;
CREATE TABLE IF NOT EXISTS sandbox.book_hall (
    id bigserial PRIMARY KEY, key text UNIQUE, task text, hall text NOT NULL,
    during tstzrange NOT NULL, active boolean NOT NULL DEFAULT true,
    -- the database itself makes overlapping bookings impossible
    EXCLUDE USING gist (hall WITH =, during WITH &&) WHERE (active)
);
CREATE TABLE IF NOT EXISTS sandbox.pay_vendor (
    id bigserial PRIMARY KEY, key text UNIQUE, task text, vendor text NOT NULL,
    amount int NOT NULL CHECK (amount > 0), active boolean NOT NULL DEFAULT true
);
CREATE TABLE IF NOT EXISTS sandbox.send_email (   -- no UNIQUE: this provider does not dedupe
    id bigserial PRIMARY KEY, key text, task text, recipient text NOT NULL,
    subject text NOT NULL, active boolean NOT NULL DEFAULT true
);
CREATE INDEX IF NOT EXISTS send_email_key ON sandbox.send_email (key);
