CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS forex_analytics;

-- Read-only role for FastAPI (least privilege)
CREATE ROLE api_reader WITH LOGIN PASSWORD 'api_reader_pass';
GRANT USAGE ON SCHEMA forex_analytics TO api_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA forex_analytics
    GRANT SELECT ON TABLES TO api_reader;