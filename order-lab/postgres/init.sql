-- Runs once, the first time the Postgres container starts with an empty volume.
-- "orders" is created by POSTGRES_DB; inventory gets its own database
-- (one database per service: they never read each other's tables).
CREATE DATABASE inventory OWNER lab;