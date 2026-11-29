-- runs first (docker executes files in db/init alphabetically).

CREATE SCHEMA IF NOT EXISTS climate;  -- raw injected data; dbt treats as read-only source
CREATE SCHEMA IF NOT EXISTS analysis; -- computed results written by python, read by power bi