-- Runs once, when the warehouse's PostgreSQL volume is empty (docker-entrypoint-initdb.d), connected
-- to the warehouse database (POSTGRES_DB, default kestrel) as POSTGRES_USER (default kestrel).
-- Airflow's metadata is not here: it has its own server, airflow-postgres.
--
--   kestrel_synth    the synthetic test day of Bonus 2, loaded apart from the real warehouse
--   kestrel_reader   the read-only role of the dashboard and the MCP server: it can read every
--                    table the pipeline creates, never write one, and a query stops after 5 s

CREATE DATABASE kestrel_synth;

CREATE ROLE kestrel_reader LOGIN PASSWORD 'kestrel_reader';
ALTER ROLE kestrel_reader SET default_transaction_read_only = on;
ALTER ROLE kestrel_reader SET statement_timeout = '5s';

DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO kestrel_reader', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE kestrel_synth TO kestrel_reader');
    -- tables, views and materialized views the pipeline creates later, in any schema
    EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I GRANT SELECT ON TABLES TO kestrel_reader', current_user);
END $$;

GRANT USAGE ON SCHEMA public TO kestrel_reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
