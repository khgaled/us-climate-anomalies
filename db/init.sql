CREATE SCHEMA IF NOT EXISTS climate; -- holds raw injected data, dbt treats as read-only source
CREATE SCHEMA IF NOT EXISTS analysis; -- holds computed results by Python 

-- CLIMATE SCHEMA
-- one row per city. loaded from config/cities.csv
CREATE TABLE climate.locations(
    location_id     INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    city_name       TEXT NOT NULL,
    state_abv       VARCHAR(2) NOT NULL,
    state_name      TEXT,
    latitude        NUMERIC(8, 5) NOT NULL CHECK (latitude  BETWEEN  -90 AND  90),
    longitude       NUMERIC(8, 5) NOT NULL CHECK (longitude BETWEEN -180 AND 180), 
    location_group  TEXT NOT NULL CHECK (location_group IN ('dc_hub', 'comparison')), -- this is for which comparison it is INT
    grid_lat        NUMERIC(6, 2) GENERATED ALWAYS AS (ROUND(Latitude * 4) / 4.0) STORED, 
                    -- STORED for spatial calcs, PostgresSQL makes generated columns VIRTUAL
    grid_lon        NUMERIC(6, 2) GENERATED ALWAYS AS (ROUND(Longitude * 4) / 4.0) STORED,
                    -- Two cities in one grid cell would be the same ERA5 time series counted twice. The database refuses it.
    UNIQUE (grid_lat, grid_lon)
    -- Natural key, used as the ON CONFLICT target when loading the CSV.
    UNIQUE (city_name, state_abbr)
);

-- for each city, load the climate for that day
CREATE TABLE climate.daily_climate (
    location_id     INT NOT NULL REFERENCES climate.locations (location_id),
    obs_date        DATE NOT NULL,
    -- NUMERIC avoids float noise, which matters because the upsert uses
    -- "IS DISTINCT FROM" to skip unchanged rows. ERA5 gives about 1 decimal.
    t_max_c         NUMERIC(5, 2) NOT NULL,
    t_min_c         NUMERIC(5, 2) NOT NULL,
    t_mean_c        NUMERIC(5, 2) NOT NULL,
    precip_mm       NUMERIC(7, 2) NOT NULL CHECK (precip_mm >= 0),

    -- optional extras. Nullable so a missing value does not reject a row whose core temperature data is fine.
    et0_fao_mm      NUMERIC(6, 2),
    shortwave_mj_m2 NUMERIC(7, 2), 
    source_model    TEXT NOT NULL DEFAULT 'era5',

    -- may update this only when values actually change (the upsert's WHEREclause), so it records when a value last changed, not last re-fetched.
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, obs_date),

    -- plausibility backstops. Starter bounds; will tune after seeing real data.
    CHECK (t_max_c >= t_min_c),
    CHECK (t_mean_c BETWEEN t_min_c AND t_max_c),
    CHECK (t_max_c BETWEEN -90 AND 60),
    CHECK (t_min_c BETWEEN -90 AND 60)
);

-- one row per pipeline run (backfill, incremental, enso, analyze).
CREATE TABLE climate.ingest_runs (
    run_id          INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mode            TEXT NOT NULL CHECK (mode IN ('backfill', 'incremental', 'enso', 'analyze')),
    start_date      DATE, -- data range requested (NULL for enso)
    end_date        DATE,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ, -- NULL while running; also reveals crashed runs
    status TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'success', 'partial', 'failed')),
    rows_fetched    INT,
    rows_inserted   INT,
    rows_updated    INT, -- updates mean revised values
    rows_rejected   INT,
    error_text      TEXT
);

-- rows that failed validation, kept with the reason and the raw payload.
CREATE TABLE climate.rejects (
    reject_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- A reject belongs to a run.
    run_id      INT NOT NULL REFERENCES climate.ingest_runs (run_id),
    location_id INT REFERENCES climate.locations (location_id),  -- NULL if the whole response failed
    obs_date    DATE,
    reason      TEXT NOT NULL,
    raw_payload JSONB, -- JSONB, not JSON: queryable and indexable
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- provenance for downloaded files (the ENSO index).
CREATE TABLE climate.source_files (
    source_file_id  INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_name       TEXT NOT NULL,
    source_url      TEXT,
    sha256          BYTEA NOT NULL UNIQUE CHECK (octet_length(sha256) = 32),
    retrieved_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    row_count       INT          
);

-- monthly ENSO index values
CREATE TABLE climate.enso_index (
    index_name      TEXT NOT NULL, -- e.g. 'RONI'
    index_version   TEXT NOT NULL, 
    -- first day of the month the value is assigned to. Confirm against NOAA's
    -- file documentation which month a 3-month value maps to (the middle one).
    enso_month      DATE NOT NULL CHECK (EXTRACT(DAY FROM month) = 1),
    -- index values are fractional (e.g. -0.7)
    index_value     NUMERIC(4, 2) CHECK (value BETWEEN -5 AND 5), -- NULL = missing sentinel
    source_file_id  INT REFERENCES climate.source_files (source_file_id),
    PRIMARY KEY (index_name, index_version, enso_month)
);


-- ANALYSIS SCHEMA (writtern by Python, read by Power BI)
-- SHARED CONVENTIONS:
--   * DOUBLE PRECISION for fitted quantities. These are model outputs, not
--     measurements, so exact decimal storage adds nothing, and it lets the
--     decomposition identity hold to floating-point precision.
--   * interval_method is part of each primary key. v0.1 stores OLS rows
--     labeled 'ols_preliminary'
--   * every table records the parameters needed to reproduce a row.


-- trend per decade of annual metrics (answers questions 3, 4, 5, 7, 12).
-- dbt's mart_trend_decadal holds the quick regr_slope point estimate; this
-- table holds the Python version with block-bootstrap intervals (v0.2).
CREATE TABLE analysis.trend_estimates (
    location_id      INT  NOT NULL REFERENCES climate.locations (location_id),
    metric           TEXT NOT NULL
                     CHECK (metric IN ('annual_mean_temp_f', 'hot_days',
                                       'cooling_degree_days_f', 'annual_precip_mm')),
    start_year       INT  NOT NULL, -- 1940 and 1980 windows
    end_year         INT  NOT NULL, -- latest COMPLETE year
    n_years          INT  NOT NULL,
    slope_per_decade DOUBLE PRECISION NOT NULL, -- units follow metric (degF per decade, days per decade...)
    -- NULL for 'point_only'. bootstrap rows must carry an interval.
    ci_low           DOUBLE PRECISION,
    ci_high          DOUBLE PRECISION,
    ci_level         DOUBLE PRECISION DEFAULT 0.95,
    interval_method  TEXT NOT NULL CHECK (interval_method IN ('point_only', 'block_bootstrap')),
    -- reproducibility of the bootstrap: block length matters because
    -- consecutive years are correlated.
    block_length_yrs INT,
    n_boot           INT,
    rng_seed         INT,
    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, metric, start_year, end_year, interval_method),
    CHECK (end_year >= start_year),
    CHECK (interval_method = 'point_only' OR (ci_low IS NOT NULL AND ci_high IS NOT NULL))
);

-- the single global lag decision. The lag is chosen once,
-- by a rule fixed BEFORE looking at city-level results. Storing the rule and
-- the evidence makes that promise auditable and guards against cherry-picking.
CREATE TABLE analysis.enso_lag_selection (
    index_name     TEXT NOT NULL,
    index_version  TEXT NOT NULL,
    lag_months     INT  NOT NULL CHECK (lag_months IN (0, 1)),
    rule           TEXT NOT NULL,   -- e.g. 'highest mean added R2 across all city-season fits'
    mean_added_r2  DOUBLE PRECISION NOT NULL,
    n_fits         INT  NOT NULL,
    chosen         BOOLEAN NOT NULL DEFAULT FALSE,
    decided_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (index_name, index_version, lag_months)
);
-- At most one chosen lag per index version.
CREATE UNIQUE INDEX one_chosen_lag
    ON analysis.enso_lag_selection (index_name, index_version) WHERE chosen;

-- one row per city x season x lag x interval method (answers question 10).
-- about 20 cities x 4 seasons x 2 lags = 160 OLS rows. Both lags are stored
-- so the lag-selection evidence exists; downstream views filter to the
-- chosen lag.
CREATE TABLE analysis.enso_fit (
    location_id      INT  NOT NULL REFERENCES climate.locations (location_id),
    season           TEXT NOT NULL CHECK (season IN ('DJF', 'MAM', 'JJA', 'SON')),
    lag_months       INT  NOT NULL CHECK (lag_months IN (0, 1)),
    index_name       TEXT NOT NULL,
    index_version    TEXT NOT NULL,
    interval_method  TEXT NOT NULL CHECK (interval_method IN ('ols_preliminary', 'block_bootstrap')),

    -- sample used
    n_years          INT  NOT NULL,   -- complete seasons only
    first_year       INT  NOT NULL,
    last_year        INT  NOT NULL,

    -- MODEL: anomaly = intercept + trend_coef * (year - trend_origin_year)/10 + enso_coef * ENSO
    -- trend_origin_year is stored because the intercept and the "trend part"
    -- are meaningless without it. Anomalies are relative to 1991-2020, so
    -- centering time on 2005.5 (the baseline midpoint) makes the trend part
    -- about zero in the baseline and positive afterwards, which is what
    -- "how much of this season's anomaly is the trend" should mean.
    trend_origin_year DOUBLE PRECISION NOT NULL,
    intercept_f       DOUBLE PRECISION NOT NULL,
    trend_coef_f_per_decade DOUBLE PRECISION NOT NULL,
    enso_coef_f_per_unit    DOUBLE PRECISION NOT NULL,

    -- uncertainty. OLS standard errors assume independent residuals, hence
    -- the 'preliminary' label. Bootstrap rows fill the same columns.
    trend_se         DOUBLE PRECISION,
    enso_se          DOUBLE PRECISION,
    trend_ci_low     DOUBLE PRECISION,
    trend_ci_high    DOUBLE PRECISION,
    enso_ci_low      DOUBLE PRECISION,
    enso_ci_high     DOUBLE PRECISION,
    -- diagnostic that justifies the preliminary label: residual lag-1
    -- autocorrelation far from 0 means the OLS intervals are too narrow.
    resid_autocorr_lag1 DOUBLE PRECISION,

    -- explanatory power. added_r2 is the number the lag rule averages.
    r2_with_enso     DOUBLE PRECISION NOT NULL,
    r2_without_enso  DOUBLE PRECISION NOT NULL,
    added_r2         DOUBLE PRECISION GENERATED ALWAYS AS (r2_with_enso - r2_without_enso) STORED,

    block_length_yrs INT,             -- bootstrap rows only
    n_boot           INT,
    rng_seed         INT,
    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, season, lag_months, index_name, index_version, interval_method),
    CHECK (last_year >= first_year)
);

-- one row per city x season x year: the observed anomaly split into parts.
CREATE TABLE analysis.enso_decomposition (
    location_id     INT NOT NULL REFERENCES climate.locations (location_id),
    season          TEXT NOT NULL CHECK (season IN ('DJF', 'MAM', 'JJA', 'SON')),
    season_year     INT NOT NULL,   
    lag_months      INT NOT NULL CHECK (lag_months IN (0, 1)),
    index_name      TEXT NOT NULL,
    index_version   TEXT NOT NULL,
    enso_value      DOUBLE PRECISION NOT NULL,  -- the index value used, so each row is auditable

    observed_anomaly_f  DOUBLE PRECISION NOT NULL,
    intercept_f         DOUBLE PRECISION NOT NULL,
    trend_part_f        DOUBLE PRECISION NOT NULL,
    enso_part_f         DOUBLE PRECISION NOT NULL,
    residual_f          DOUBLE PRECISION NOT NULL,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, season, season_year, lag_months, index_name, index_version),
    -- the identity from pytest plan, enforced by the database too.
    -- tolerance covers floating point, not modeling slack.
    CHECK (ABS(observed_anomaly_f
               - (intercept_f + trend_part_f + enso_part_f + residual_f)) < 1e-9)
);

-- time of emergence. One row per city x metric x definition,
CREATE TABLE analysis.emergence (
    location_id        INT  NOT NULL REFERENCES climate.locations (location_id),
    metric             TEXT NOT NULL DEFAULT 'annual_mean_temp_f',
    -- def parameters are part of the key to show sensitivity
    -- (for example 1.5 vs 2 standard deviations, 10 vs 15 year windows).
    window_years       INT  NOT NULL DEFAULT 10,
    threshold_sd       DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    baseline_start     INT  NOT NULL DEFAULT 1991,
    baseline_end       INT  NOT NULL DEFAULT 2020,
    baseline_sd_f      DOUBLE PRECISION NOT NULL,  -- the "noise" yardstick actually used
    -- NULL means "has not emerged yet", which is a real result. Do not use
    -- a sentinel like 9999; it would corrupt averages and charts.
    emergence_year      INT,
    last_year_evaluated INT NOT NULL,   -- distinguishes "not emerged" from "not tested"
    computed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, metric, window_years, threshold_sd, baseline_start, baseline_end),
    CHECK (emergence_year IS NULL OR emergence_year <= last_year_evaluated)
);

-- change in likelihood of a hot day, early period vs recent period
-- descriptive ratio, not an attribution statement.
CREATE TABLE analysis.likelihood_change (
    location_id      INT  NOT NULL REFERENCES climate.locations (location_id),
    metric           TEXT NOT NULL DEFAULT 'hot_day_frequency',
    early_start      INT  NOT NULL DEFAULT 1940,
    early_end        INT  NOT NULL DEFAULT 1969,
    recent_start     INT  NOT NULL DEFAULT 1996,
    recent_end       INT  NOT NULL DEFAULT 2025,
    -- fractions of days, 0 to 1. By construction the 1991-2020 baseline sits
    -- near 0.05, so the early period is expected to be BELOW 0.05.
    early_freq       DOUBLE PRECISION NOT NULL CHECK (early_freq  BETWEEN 0 AND 1),
    recent_freq      DOUBLE PRECISION NOT NULL CHECK (recent_freq BETWEEN 0 AND 1),
    -- NULL if early_freq = 0 (ratio undefined). The interval still says something.
    ratio            DOUBLE PRECISION,
    ci_low           DOUBLE PRECISION,
    ci_high          DOUBLE PRECISION,
    ci_level         DOUBLE PRECISION DEFAULT 0.95,
    -- bootstrap in blocks of years, because hot days cluster within and across years.
    block_length_yrs INT,
    n_boot           INT,
    rng_seed         INT,
    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, metric, early_start, early_end, recent_start, recent_end),
    CHECK (early_end >= early_start AND recent_end >= recent_start)
);
