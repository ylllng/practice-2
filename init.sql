CREATE TABLE accounts (
    id integer PRIMARY KEY, owner_name text NOT NULL, effective_at timestamptz NOT NULL
);
CREATE TABLE orders (
    id integer PRIMARY KEY, status text NOT NULL, effective_at timestamptz NOT NULL
);
CREATE PUBLICATION directory_changes FOR TABLE accounts, orders;
SELECT pg_create_logical_replication_slot('directory_slot', 'pgoutput');
