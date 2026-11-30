CREATE TABLE orders (
    order_id text PRIMARY KEY,
    status text NOT NULL
);
CREATE TABLE outbox (
    sequence bigserial UNIQUE,
    event_id text PRIMARY KEY,
    order_id text NOT NULL,
    payload text NOT NULL,
    published boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE processed_events (
    event_id text PRIMARY KEY
);
CREATE TABLE order_results (
    order_id text PRIMARY KEY,
    status text NOT NULL,
    applied_count integer NOT NULL
);
