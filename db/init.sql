CREATE SCHEMA IF NOT EXISTS climate; -- holds raw injected data, dbt treats as read-only source
CREATE SCHEMA IF NOT EXISTS analysis; -- holds computed results 

-- climate
CREATE TABLE climate.