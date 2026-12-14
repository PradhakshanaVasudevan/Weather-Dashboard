-- Create a dedicated database for Apache Airflow metadata
-- (PostgreSQL creates POSTGRES_DB=weather_db automatically)
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
