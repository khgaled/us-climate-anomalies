-- 03_analysis.sql
-- results layer written by python. requires 02_climate.sql (foreign keys into climate).

-- ANALYSIS SCHEMA (written by python, read by power bi)
-- shared conventions:
--   * double precision for fitted quantities. these are model outputs, not
--     measurements, so exact decimal storage adds nothing, and it lets the
--     decomposition identity hold to floating-point precision.
--   * interval_method is part of each primary key. v0.1 stores ols rows
--     labeled 'ols_preliminary'.
--   * every table records the parameters needed to reproduce a row, and a
--     run_id pointing at the pipeline run that produced it.

-- trend per decade of annual metrics (answers questions 3, 4, 5, 7, 12).
-- dbt's mart_trend_decadal holds the quick regr_slope point estimate; this
-- table holds the python version with block-bootstrap intervals (v0.2).
CREATE TABLE analysis.trend_estimates (
    location_id      INT  NOT NULL REFERENCES climate.locations (location_id),
    metric           TEXT NOT NULL
                     CHECK (metric IN ('annual_mean_temp_f', 'hot_days',
                                       'cooling_degree_days_f', 'annual_precip_mm')),
    start_year       INT  NOT NULL,   -- 1940 and 1980 windows
    end_year         INT  NOT NULL,   -- latest complete year
    n_years          INT  NOT NULL,
    slope_per_decade DOUBLE PRECISION NOT NULL,  -- units follow metric (degf per decade, days per decade...)
    -- null for 'point_only'. bootstrap rows must carry an interval.
    ci_low           DOUBLE PRECISION,
    ci_high          DOUBLE PRECISION,
    ci_level         DOUBLE PRECISION DEFAULT 0.95,
    interval_method  TEXT NOT NULL CHECK (interval_method IN ('point_only', 'block_bootstrap')),
    -- reproducibility of the bootstrap: block length matters because
    -- consecutive years are correlated.
    block_length_yrs INT,
    n_boot           INT,
    rng_seed         INT,
    run_id           INT REFERENCES climate.ingest_runs (run_id),
    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, metric, start_year, end_year, interval_method),
    CHECK (end_year >= start_year),
    CHECK (interval_method = 'point_only'
           OR (ci_low IS NOT NULL AND ci_high IS NOT NULL
               AND block_length_yrs IS NOT NULL AND n_boot IS NOT NULL)),
    CHECK (ci_low IS NULL OR ci_high IS NULL OR ci_low <= ci_high)
);

-- the single global lag decision. the lag is chosen once, by a rule fixed
-- before looking at city-level results. storing the rule and the evidence
-- makes that promise auditable and guards against cherry-picking.
CREATE TABLE analysis.enso_lag_selection (
    index_name     TEXT NOT NULL,
    index_version  TEXT NOT NULL,
    lag_months     INT  NOT NULL CHECK (lag_months IN (0, 1)),
    rule           TEXT NOT NULL,   -- e.g. 'highest mean added r2 across all city-season fits'
    mean_added_r2  DOUBLE PRECISION NOT NULL,
    n_fits         INT  NOT NULL,
    chosen         BOOLEAN NOT NULL DEFAULT FALSE,
    run_id         INT REFERENCES climate.ingest_runs (run_id),
    decided_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (index_name, index_version, lag_months),
    FOREIGN KEY (index_name, index_version)
        REFERENCES climate.enso_index_versions (index_name, index_version)
);
-- at most one chosen lag per index version.
CREATE UNIQUE INDEX one_chosen_lag
    ON analysis.enso_lag_selection (index_name, index_version) WHERE chosen;

-- one row per city x season x lag x interval method (answers question 10).
-- about 20 cities x 4 seasons x 2 lags = 160 ols rows. both lags are stored
-- so the lag-selection evidence exists; downstream views filter to the
-- chosen lag.
-- season year convention: djf is labeled by the year of its january and
-- february (so djf 2020 = dec 2019 + jan 2020 + feb 2020). complete seasons only.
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

    -- model: anomaly = intercept + trend_coef * (year - trend_origin_year)/10 + enso_coef * enso
    -- trend_origin_year is stored because the intercept and the "trend part"
    -- are meaningless without it. anomalies are relative to 1991-2020, so
    -- centering time on 2005.5 (the baseline midpoint) makes the trend part
    -- about zero in the baseline and positive afterwards, which is what
    -- "how much of this season's anomaly is the trend" should mean.
    trend_origin_year       DOUBLE PRECISION NOT NULL,
    intercept_f             DOUBLE PRECISION NOT NULL,
    trend_coef_f_per_decade DOUBLE PRECISION NOT NULL,
    enso_coef_f_per_unit    DOUBLE PRECISION NOT NULL,

    -- uncertainty. ols standard errors assume independent residuals, hence
    -- the 'preliminary' label. bootstrap rows fill the same columns.
    trend_se         DOUBLE PRECISION,
    enso_se          DOUBLE PRECISION,
    trend_ci_low     DOUBLE PRECISION,
    trend_ci_high    DOUBLE PRECISION,
    enso_ci_low      DOUBLE PRECISION,
    enso_ci_high     DOUBLE PRECISION,
    -- diagnostic that justifies the preliminary label: residual lag-1
    -- autocorrelation far from 0 means the ols intervals are too narrow.
    resid_autocorr_lag1 DOUBLE PRECISION,

    -- explanatory power. added_r2 is the number the lag rule averages.
    r2_with_enso     DOUBLE PRECISION NOT NULL,
    r2_without_enso  DOUBLE PRECISION NOT NULL,
    added_r2         DOUBLE PRECISION GENERATED ALWAYS AS (r2_with_enso - r2_without_enso) STORED,

    block_length_yrs INT,             -- bootstrap rows only
    n_boot           INT,
    rng_seed         INT,
    run_id           INT REFERENCES climate.ingest_runs (run_id),
    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, season, lag_months, index_name, index_version, interval_method),
    FOREIGN KEY (index_name, index_version)
        REFERENCES climate.enso_index_versions (index_name, index_version),
    CHECK (last_year >= first_year),
    CHECK (interval_method = 'ols_preliminary'
           OR (trend_ci_low IS NOT NULL AND trend_ci_high IS NOT NULL
               AND enso_ci_low IS NOT NULL AND enso_ci_high IS NOT NULL
               AND block_length_yrs IS NOT NULL AND n_boot IS NOT NULL))
);

-- one row per city x season x year: the observed anomaly split into parts.
-- uses the point-estimate coefficients, which are identical across interval
-- methods, so this table is deliberately not keyed to interval_method.
CREATE TABLE analysis.enso_decomposition (
    location_id     INT NOT NULL REFERENCES climate.locations (location_id),
    season          TEXT NOT NULL CHECK (season IN ('DJF', 'MAM', 'JJA', 'SON')),
    season_year     INT NOT NULL,     -- same convention as enso_fit
    lag_months      INT NOT NULL CHECK (lag_months IN (0, 1)),
    index_name      TEXT NOT NULL,
    index_version   TEXT NOT NULL,
    enso_value      DOUBLE PRECISION NOT NULL,  -- the index value used, so each row is auditable

    observed_anomaly_f  DOUBLE PRECISION NOT NULL,
    intercept_f         DOUBLE PRECISION NOT NULL,
    trend_part_f        DOUBLE PRECISION NOT NULL,
    enso_part_f         DOUBLE PRECISION NOT NULL,
    residual_f          DOUBLE PRECISION NOT NULL,
    run_id              INT REFERENCES climate.ingest_runs (run_id),
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, season, season_year, lag_months, index_name, index_version),
    FOREIGN KEY (index_name, index_version)
        REFERENCES climate.enso_index_versions (index_name, index_version),
    -- the identity from the pytest plan, enforced by the database too.
    -- tolerance covers floating point, not modeling slack.
    CHECK (ABS(observed_anomaly_f
               - (intercept_f + trend_part_f + enso_part_f + residual_f)) < 1e-9)
);

-- time of emergence. one row per city x metric x definition.
CREATE TABLE analysis.emergence (
    location_id        INT  NOT NULL REFERENCES climate.locations (location_id),
    metric             TEXT NOT NULL DEFAULT 'annual_mean_temp_f',
    -- definition parameters are part of the key to show sensitivity
    -- (for example 1.5 vs 2 standard deviations, 10 vs 15 year windows).
    window_years       INT  NOT NULL DEFAULT 10,
    threshold_sd       DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    baseline_start     INT  NOT NULL DEFAULT 1991,
    baseline_end       INT  NOT NULL DEFAULT 2020,
    baseline_sd_f      DOUBLE PRECISION NOT NULL,  -- the "noise" yardstick actually used
    -- null means "has not emerged yet", which is a real result. do not use
    -- a sentinel like 9999; it would corrupt averages and charts.
    emergence_year      INT,
    last_year_evaluated INT NOT NULL,   -- distinguishes "not emerged" from "not tested"
    run_id             INT REFERENCES climate.ingest_runs (run_id),
    computed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, metric, window_years, threshold_sd, baseline_start, baseline_end),
    CHECK (emergence_year IS NULL OR emergence_year <= last_year_evaluated)
);

-- change in likelihood of a hot day, early period vs recent period.
-- descriptive ratio, not an attribution statement.
CREATE TABLE analysis.likelihood_change (
    location_id      INT  NOT NULL REFERENCES climate.locations (location_id),
    metric           TEXT NOT NULL DEFAULT 'hot_day_frequency',
    early_start      INT  NOT NULL DEFAULT 1940,
    early_end        INT  NOT NULL DEFAULT 1969,
    recent_start     INT  NOT NULL DEFAULT 1996,
    recent_end       INT  NOT NULL DEFAULT 2025,
    -- fractions of days, 0 to 1. by construction the 1991-2020 baseline sits
    -- near 0.05, so the early period is expected to be below 0.05.
    early_freq       DOUBLE PRECISION NOT NULL CHECK (early_freq  BETWEEN 0 AND 1),
    recent_freq      DOUBLE PRECISION NOT NULL CHECK (recent_freq BETWEEN 0 AND 1),
    -- null if early_freq = 0 (ratio undefined). the interval still says something.
    ratio            DOUBLE PRECISION,
    ci_low           DOUBLE PRECISION,
    ci_high          DOUBLE PRECISION,
    ci_level         DOUBLE PRECISION DEFAULT 0.95,
    -- bootstrap in blocks of years, because hot days cluster within and across years.
    block_length_yrs INT,
    n_boot           INT,
    rng_seed         INT,
    run_id           INT REFERENCES climate.ingest_runs (run_id),
    computed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, metric, early_start, early_end, recent_start, recent_end),
    CHECK (early_end >= early_start AND recent_end >= recent_start),
    CHECK (ci_low IS NULL OR ci_high IS NULL OR ci_low <= ci_high)
);