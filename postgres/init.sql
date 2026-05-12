-- Postgres init: create analytics schema for Phase 2 Gold tables.
-- Tables themselves are created by Spark jobs in Phase 2.
CREATE SCHEMA IF NOT EXISTS analytics;
GRANT ALL ON SCHEMA analytics TO CURRENT_USER;
