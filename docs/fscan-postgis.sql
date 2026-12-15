-- Run as the database administrator or migration role. Grant readers SELECT separately.
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA IF NOT EXISTS fscan;

CREATE TABLE IF NOT EXISTS fscan.revisions (
    dataset text NOT NULL CHECK (dataset ~ '^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$'),
    revision bigint NOT NULL CHECK (revision > 0),
    created_at timestamptz NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (dataset, revision)
);

CREATE OR REPLACE FUNCTION fscan.scale_rank(span double precision)
RETURNS integer LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN span < 360.0 / 1048576.0 THEN 21
           ELSE GREATEST(1, floor(log(2, 360::numeric / span::numeric))::integer) END
$$;

CREATE TABLE IF NOT EXISTS fscan.features (
    dataset text NOT NULL,
    revision bigint NOT NULL,
    source text NOT NULL CHECK (source ~ '^[A-Za-z0-9_-]{1,63}$'),
    feature_id text NOT NULL CHECK (feature_id ~ '^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$'),
    level integer NOT NULL CHECK (level BETWEEN 0 AND 10000),
    label text NOT NULL CHECK (length(label) BETWEEN 1 AND 512),
    attributes jsonb NOT NULL DEFAULT '{}' CHECK (
        jsonb_typeof(attributes) = 'object' AND octet_length(attributes::text) <= 65536),
    geom geometry(MultiPolygon, 4326) NOT NULL CHECK (
        NOT ST_IsEmpty(geom) AND ST_IsValid(geom) AND ST_Area(geom) > 0
        AND ST_NPoints(geom) <= 100000
        AND ST_XMin(geom) >= -180 AND ST_XMax(geom) <= 180
        AND ST_YMin(geom) >= -90 AND ST_YMax(geom) <= 90),
    scale_rank integer GENERATED ALWAYS AS (
        fscan.scale_rank(GREATEST(ST_XMax(geom) - ST_XMin(geom), ST_YMax(geom) - ST_YMin(geom)))
    ) STORED,
    PRIMARY KEY (dataset, revision, source, feature_id),
    FOREIGN KEY (dataset, revision) REFERENCES fscan.revisions (dataset, revision)
);

CREATE TABLE IF NOT EXISTS fscan.active_datasets (
    dataset text PRIMARY KEY,
    revision bigint NOT NULL,
    FOREIGN KEY (dataset, revision) REFERENCES fscan.revisions (dataset, revision)
);

CREATE INDEX IF NOT EXISTS fscan_features_geometry ON fscan.features USING gist (geom);
CREATE INDEX IF NOT EXISTS fscan_features_rank ON fscan.features (dataset, revision, scale_rank);
CREATE INDEX IF NOT EXISTS fscan_features_level ON fscan.features (dataset, revision, level);

CREATE OR REPLACE FUNCTION fscan.activate_revision(target_dataset text, target_revision bigint)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM fscan.features
                   WHERE dataset = target_dataset AND revision = target_revision) THEN
        RAISE EXCEPTION 'Cannot activate an empty FSCAN revision';
    END IF;
    INSERT INTO fscan.active_datasets (dataset, revision)
    VALUES (target_dataset, target_revision)
    ON CONFLICT (dataset) DO UPDATE SET revision = EXCLUDED.revision;
END;
$$;

REVOKE EXECUTE ON FUNCTION fscan.activate_revision(text, bigint) FROM PUBLIC;
