-- docker/postgres/init.sql
-- Runs once on first container start via /docker-entrypoint-initdb.d/
-- Executed as the POSTGRES_USER (wildfire) which has superuser privileges
-- in the official postgres Docker image.
--
-- The 'wildfire' database is already created by POSTGRES_DB env var.
-- This script creates the airflow metadata database and all pipeline tables.

-- ─────────────────────────────────────────────────────────────────────
-- Airflow metadata database
-- ─────────────────────────────────────────────────────────────────────

CREATE DATABASE airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO wildfire;


-- ─────────────────────────────────────────────────────────────────────
-- Pipeline tables (wildfire database)
-- ─────────────────────────────────────────────────────────────────────

\connect wildfire

-- Spatial extensions for T3 population exposure radius queries.
-- cube: prerequisite for earthdistance.
-- earthdistance: provides ll_to_earth() and earth_distance() functions.
CREATE EXTENSION IF NOT EXISTS cube;
CREATE EXTENSION IF NOT EXISTS earthdistance;


-- ── Raw: fire detections ───────────────────────────────────────────

CREATE TABLE raw_fire_detections (
    id              BIGSERIAL           PRIMARY KEY,

    latitude        DOUBLE PRECISION    NOT NULL,
    longitude       DOUBLE PRECISION    NOT NULL,

    -- VIIRS brightness channels (null for MODIS rows if added in future)
    bright_ti4      REAL,
    bright_ti5      REAL,

    -- MODIS brightness channels (null for VIIRS rows)
    brightness      REAL,
    bright_t31      REAL,

    scan            REAL                NOT NULL,
    track           REAL                NOT NULL,

    acq_date        DATE                NOT NULL,
    acq_time        SMALLINT            NOT NULL,
    -- HHMM integer without leading zeros: 22 = 00:22 UTC, 204 = 02:04 UTC
    acq_datetime    TIMESTAMPTZ,
    -- Computed on ingest from acq_date + ZFILL(acq_time, 4)

    satellite       VARCHAR(10)         NOT NULL,
    instrument      VARCHAR(10)         NOT NULL,
    confidence      VARCHAR(5),
    -- VIIRS: 'l' / 'n' / 'h'  |  MODIS: integer string '0'-'100'
    version         VARCHAR(10),
    frp             REAL,
    daynight        CHAR(1),
    type            SMALLINT,
    -- NULL for NRT rows. SP rows: 0=vegetation, 1=volcano, 2=static, 3=offshore

    dataset_id      VARCHAR(20)         NOT NULL,
    region          VARCHAR(30),
    ingested_at     TIMESTAMPTZ         NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_raw_fire_dedup
    ON raw_fire_detections (latitude, longitude, acq_datetime)
    WHERE acq_datetime IS NOT NULL;
-- Deduplication index used by T6 stream consumer.
-- Partial index (WHERE NOT NULL) because NULL acq_datetime rows cannot
-- be deduplicated this way and are handled separately.

CREATE INDEX idx_raw_fire_acq_date
    ON raw_fire_detections (acq_date DESC);

CREATE INDEX idx_raw_fire_region_date
    ON raw_fire_detections (region, acq_date DESC);


-- ── Raw: weather readings ──────────────────────────────────────────

CREATE TABLE raw_weather_readings (
    id                              BIGSERIAL           PRIMARY KEY,

    requested_lat                   DOUBLE PRECISION    NOT NULL,
    requested_lon                   DOUBLE PRECISION    NOT NULL,
    snapped_lat                     DOUBLE PRECISION    NOT NULL,
    snapped_lon                     DOUBLE PRECISION    NOT NULL,
    elevation                       REAL,

    weather_date                    DATE                NOT NULL,

    temperature_2m_max              REAL,               -- degC
    temperature_2m_min              REAL,               -- degC
    precipitation_sum               REAL,               -- mm
    wind_speed_10m_max              REAL,               -- km/h
    wind_direction_10m_dominant     SMALLINT,           -- degrees 0-360
    wind_gusts_10m_max              REAL,               -- km/h

    source                          VARCHAR(10)         NOT NULL DEFAULT 'archive',
    ingested_at                     TIMESTAMPTZ         NOT NULL DEFAULT NOW(),

    UNIQUE (requested_lat, requested_lon, weather_date)
    -- Cache key: prevents duplicate API calls for the same location+date.
);


-- ── Reference: GeoNames cities ────────────────────────────────────

CREATE TABLE geonames_cities (
    geonameid       INTEGER             PRIMARY KEY,

    name            VARCHAR(200)        NOT NULL,
    asciiname       VARCHAR(200)        NOT NULL,
    -- alternatenames column deliberately excluded (unused, can be 500+ chars)

    latitude        DOUBLE PRECISION    NOT NULL,
    longitude       DOUBLE PRECISION    NOT NULL,

    country_code    CHAR(2)             NOT NULL,
    admin1_code     VARCHAR(20),        -- NULL for 94 rows (0.06%)

    population      BIGINT              NOT NULL,
    -- 0 for 7.1% of rows: real localities with missing census data.

    timezone        VARCHAR(50)         NOT NULL,
    ingested_at     TIMESTAMPTZ         NOT NULL DEFAULT NOW()
);

-- Spatial index for T3 radius queries using earthdistance.
CREATE INDEX idx_geonames_ll
    ON geonames_cities
    USING gist (ll_to_earth(latitude, longitude));

CREATE INDEX idx_geonames_country
    ON geonames_cities (country_code);


-- ── Trigger function: keep updated_at current on every UPDATE ─────
-- Used by fire_incidents. Defined once here, referenced by the trigger
-- below. Any future table that needs updated_at maintenance reuses the
-- same function.

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;


-- ── Derived: fire incidents ────────────────────────────────────────

CREATE TABLE fire_incidents (
    incident_id             BIGSERIAL           PRIMARY KEY,

    -- Cluster identity (T1 upsert key)
    grid_lat                REAL                NOT NULL,
    grid_lon                REAL                NOT NULL,
    week_bucket             DATE                NOT NULL,
    -- The Monday of the ISO week of first_detected_at, stored as a DATE.
    -- Example: a detection on 2024-07-17 (Wednesday of W29) maps to
    -- week_bucket = 2024-07-15 (Monday of W29).
    -- Compute in Python: acq_date - timedelta(days=acq_date.weekday())
    -- Do NOT store as an ISO string (e.g. '2024-W29'). DATE enables
    -- range queries and comparisons without string parsing.

    centroid_lat            DOUBLE PRECISION    NOT NULL,
    centroid_lon            DOUBLE PRECISION    NOT NULL,

    first_detected_at       TIMESTAMPTZ         NOT NULL,
    last_detected_at        TIMESTAMPTZ         NOT NULL,

    detection_count         INTEGER             NOT NULL CHECK (detection_count >= 1),
    mean_frp                REAL,
    max_frp                 REAL,
    max_brightness          REAL,

    region                  VARCHAR(30),

    -- FIX: TEXT[] instead of TEXT so individual dataset IDs can be
    -- queried without LIKE. Example: WHERE 'VIIRS_SNPP_NRT' = ANY(source_dataset_ids)
    source_dataset_ids      TEXT[]              NOT NULL DEFAULT '{}',
    source_detection_ids    BIGINT[]            NOT NULL,

    -- Downstream enrichment flags
    weather_enriched        BOOLEAN             NOT NULL DEFAULT FALSE,
    exposure_scored         BOOLEAN             NOT NULL DEFAULT FALSE,
    aq_coverage             BOOLEAN,
    -- NULL = not yet assessed
    -- FALSE = no stations within 25km (N Africa, sub-Saharan Africa)
    -- TRUE = stations exist (California, SE Asia)
    -- Set in V3. Leave NULL for all V1 incidents.

    created_at              TIMESTAMPTZ         NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ         NOT NULL DEFAULT NOW()
    -- updated_at is maintained by trg_fire_incidents_updated_at below.
    -- It reflects the last time any field on this row changed, including
    -- centroid updates from T6 streaming incremental clustering.
);

-- T1 upsert key
CREATE UNIQUE INDEX idx_fire_incidents_cluster
    ON fire_incidents (grid_lat, grid_lon, week_bucket);

-- T6 spatial lookup: find existing incidents near a streaming detection
CREATE INDEX idx_fire_incidents_centroid
    ON fire_incidents (centroid_lat, centroid_lon);

CREATE INDEX idx_fire_incidents_last_detected
    ON fire_incidents (last_detected_at DESC);

-- T2 and T3 pending-work queries
CREATE INDEX idx_fire_incidents_unenriched
    ON fire_incidents (weather_enriched, exposure_scored)
    WHERE weather_enriched = FALSE OR exposure_scored = FALSE;

-- Trigger: update updated_at on every row modification.
-- Required because T6 does incremental upserts (centroid, detection_count,
-- frp) on existing incidents. Without this trigger, updated_at stays at
-- the creation timestamp and is useless for freshness checks.
CREATE TRIGGER trg_fire_incidents_updated_at
    BEFORE UPDATE ON fire_incidents
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();


-- ── Derived: fire incidents with weather ──────────────────────────

CREATE TABLE fire_incidents_weather (
    id                              BIGSERIAL       PRIMARY KEY,

    incident_id                     BIGINT          NOT NULL
                                    REFERENCES fire_incidents (incident_id)
                                    ON DELETE CASCADE,

    weather_date                    DATE            NOT NULL,
    requested_lat                   DOUBLE PRECISION NOT NULL,
    requested_lon                   DOUBLE PRECISION NOT NULL,
    snapped_lat                     DOUBLE PRECISION NOT NULL,
    snapped_lon                     DOUBLE PRECISION NOT NULL,
    elevation                       REAL,

    temperature_2m_max              REAL,
    temperature_2m_min              REAL,
    precipitation_sum               REAL,
    wind_speed_10m_max              REAL,
    wind_direction_10m_dominant     SMALLINT,
    wind_gusts_10m_max              REAL,

    weather_source                  VARCHAR(10)     NOT NULL DEFAULT 'archive',
    enriched_at                     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    UNIQUE (incident_id)
);

CREATE INDEX idx_fiw_incident ON fire_incidents_weather (incident_id);


-- ── Derived: population exposure per incident ─────────────────────

CREATE TABLE fire_population_exposure (
    id                          BIGSERIAL       PRIMARY KEY,

    incident_id                 BIGINT          NOT NULL
                                REFERENCES fire_incidents (incident_id)
                                ON DELETE CASCADE,

    radius_km                   REAL            NOT NULL,

    total_exposed_population    BIGINT          NOT NULL DEFAULT 0,
    city_count                  INTEGER         NOT NULL DEFAULT 0,

    nearest_city_name           VARCHAR(200),
    nearest_city_distance_km    REAL,
    nearest_city_population     BIGINT,

    computed_at                 TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    UNIQUE (incident_id)
);

CREATE INDEX idx_fpe_incident   ON fire_population_exposure (incident_id);
CREATE INDEX idx_fpe_population ON fire_population_exposure (total_exposed_population DESC);


-- ── Derived: cities near each fire ───────────────────────────────

CREATE TABLE fire_population_exposure_cities (
    id              BIGSERIAL       PRIMARY KEY,

    incident_id     BIGINT          NOT NULL
                    REFERENCES fire_incidents (incident_id)
                    ON DELETE CASCADE,

    geonameid       INTEGER         NOT NULL
                    REFERENCES geonames_cities (geonameid)
                    ON DELETE RESTRICT,

    city_name       VARCHAR(200)    NOT NULL,
    country_code    CHAR(2)         NOT NULL,
    admin1_code     VARCHAR(20),
    population      BIGINT          NOT NULL,
    distance_km     REAL            NOT NULL CHECK (distance_km >= 0),

    UNIQUE (incident_id, geonameid)
);

CREATE INDEX idx_fpec_incident
    ON fire_population_exposure_cities (incident_id);

CREATE INDEX idx_fpec_incident_distance
    ON fire_population_exposure_cities (incident_id, distance_km ASC);

CREATE INDEX idx_fpec_geonameid
    ON fire_population_exposure_cities (geonameid);
