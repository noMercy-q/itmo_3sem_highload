CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY 'bd1df0cad469c61273b3dc3d97c47a31001a73f4c7e410cc4e59bb810244a27b';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS readonly = 1,
         max_memory_usage = 2147483648,
         max_execution_time = 30,
         max_threads = 1
TO analyst_ro;

GRANT SELECT ON hw4.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
