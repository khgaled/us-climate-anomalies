-- 02_climate.sql
-- raw layer: reference data, daily observations, run log and provenance.
-- requires 01_schemas.sql.

-- CLIMATE SCHEMA

-- one row per city. loaded from config/cities.csv
CREATE TABLE climate.locations (
    location_id     INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    city_name       TEXT NOT NULL,
    state_abbr      VARCHAR(2) NOT NULL,
    state_name      TEXT,
    latitude        NUMERIC(8, 5) NOT NULL CHECK (latitude  BETWEEN  -90 AND  90),
    longitude       NUMERIC(8, 5) NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    location_group  TEXT NOT NULL CHECK (location_group IN ('dc_hub', 'comparison')),
    -- approximate 0.25-degree grid cell, snapped from the city coordinates.
    grid_lat        NUMERIC(6, 2) GENERATED ALWAYS AS (ROUND(latitude  * 4) / 4.0) STORED,
    grid_lon        NUMERIC(6, 2) GENERATED ALWAYS AS (ROUND(longitude * 4) / 4.0) STORED,
    -- the grid cell the api actually returned. filled after the first successful
    -- fetch; the snap above is only a heuristic, so this is the authoritative check.
    api_lat         NUMERIC(8, 5),
    api_lon         NUMERIC(8, 5),
    -- two cities in one grid cell would be the same era5 time series counted
    -- twice. the database refuses it.
    UNIQUE (grid_lat, grid_lon),
    UNIQUE (api_lat, api_lon),            -- nulls are allowed until first fetch
    -- natural key, used as the on conflict target when loading the csv.
    UNIQUE (city_name, state_abbr)
);

-- one row per pipeline run (backfill, incremental, enso, analyze).
-- created before daily_climate so data and results can point back to a run.
CREATE TABLE climate.ingest_runs (
    run_id          INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mode            TEXT NOT NULL CHECK (mode IN ('backfill', 'incremental', 'enso', 'analyze')),
    start_date      DATE, -- data range requested (null for enso)
    end_date        DATE,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ, -- null while running; also reveals crashed runs
    status          TEXT NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'success', 'partial', 'failed')),
    rows_fetched    INT,
    rows_inserted   INT,
    rows_updated    INT, -- updates mean revised values
    rows_rejected   INT,
    error_text      TEXT,
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);

-- one row per city per day
CREATE TABLE climate.daily_climate (
    location_id     INT  NOT NULL REFERENCES climate.locations (location_id),
    obs_date        DATE NOT NULL CHECK (obs_date >= DATE '1940-01-01'),  -- era5 start
    -- numeric avoids float noise, which matters because the upsert uses
    -- is distinct from to skip unchanged rows. era5 gives about 1 decimal.
    t_max_c         NUMERIC(5, 2) NOT NULL,
    t_min_c         NUMERIC(5, 2) NOT NULL,
    t_mean_c        NUMERIC(5, 2) NOT NULL,
    -- nullable: reanalysis precipitation is less reliable than temperature, and a
    -- missing value should not reject a row whose core temperature data is fine.
    -- downstream annual sums must handle nulls deliberately.
    precip_mm       NUMERIC(7, 2) CHECK (precip_mm >= 0),

    -- optional extras (not used by any readme question yet)
    et0_fao_mm      NUMERIC(6, 2),
    shortwave_mj_m2 NUMERIC(7, 2),
    source_model    TEXT NOT NULL DEFAULT 'era5',

    -- updated only when values actually change (the upsert's where clause), so it
    -- records when a value last changed, not when it was last re-fetched.
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- the run that last inserted or changed this row.
    last_run_id     INT REFERENCES climate.ingest_runs (run_id),
    PRIMARY KEY (location_id, obs_date),

    -- plausibility backstops. starter bounds; tune after seeing real data.
    CHECK (t_max_c >= t_min_c),
    CHECK (t_mean_c BETWEEN t_min_c AND t_max_c),
    CHECK (t_max_c BETWEEN -90 AND 60),
    CHECK (t_min_c BETWEEN -90 AND 60)
);
-- the primary key serves per-city range scans; this serves "all cities, last n days"
CREATE INDEX daily_climate_obs_date_idx ON climate.daily_climate (obs_date);

-- history of revised values, so the revision report (readme q13) has something
-- to compare against. the upsert writes one row here whenever it changes a value.
CREATE TABLE climate.daily_climate_revisions (
    revision_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    location_id     INT  NOT NULL,
    obs_date        DATE NOT NULL,
    run_id          INT  NOT NULL REFERENCES climate.ingest_runs (run_id),
    old_t_max_c     NUMERIC(5, 2),
    new_t_max_c     NUMERIC(5, 2),
    old_t_min_c     NUMERIC(5, 2),
    new_t_min_c     NUMERIC(5, 2),
    old_t_mean_c    NUMERIC(5, 2),
    new_t_mean_c    NUMERIC(5, 2),
    old_precip_mm   NUMERIC(7, 2),
    new_precip_mm   NUMERIC(7, 2),
    revised_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (location_id, obs_date)
        REFERENCES climate.daily_climate (location_id, obs_date)
);
CREATE INDEX daily_climate_revisions_key_idx
    ON climate.daily_climate_revisions (location_id, obs_date);

-- rows that failed validation, kept with the reason and the raw payload.
CREATE TABLE climate.rejects (
    reject_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      INT NOT NULL REFERENCES climate.ingest_runs (run_id),
    location_id INT REFERENCES climate.locations (location_id),  -- null if the whole response failed
    obs_date    DATE,
    reason      TEXT NOT NULL,
    raw_payload JSONB,      -- jsonb, not json: queryable and indexable
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX rejects_run_idx ON climate.rejects (run_id);

-- provenance for downloaded files (the enso index).
CREATE TABLE climate.source_files (
    source_file_id  INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_name       TEXT NOT NULL,
    source_url      TEXT,
    sha256          BYTEA NOT NULL UNIQUE CHECK (octet_length(sha256) = 32),
    retrieved_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    row_count       INT
);

-- which enso index definitions exist (e.g. oni, roni v1). gives the other
-- enso tables a real foreign key instead of repeated free text.
CREATE TABLE climate.enso_index_versions (
    index_name      TEXT NOT NULL,   -- e.g. 'roni'
    index_version   TEXT NOT NULL,
    notes           TEXT,            -- e.g. noaa adoption date, source documentation
    PRIMARY KEY (index_name, index_version)
);

-- monthly enso index values
CREATE TABLE climate.enso_index (
    index_name      TEXT NOT NULL,
    index_version   TEXT NOT NULL,
    -- first day of the month the value is assigned to. confirm against noaa's
    -- file documentation which month a 3-month value maps to (the middle one).
    enso_month      DATE NOT NULL CHECK (EXTRACT(DAY FROM enso_month) = 1),
    -- index values are fractional (e.g. -0.7); null = missing sentinel
    index_value     NUMERIC(4, 2) CHECK (index_value BETWEEN -5 AND 5),
    source_file_id  INT REFERENCES climate.source_files (source_file_id),
    PRIMARY KEY (index_name, index_version, enso_month),
    FOREIGN KEY (index_name, index_version)
        REFERENCES climate.enso_index_versions (index_name, index_version)
);