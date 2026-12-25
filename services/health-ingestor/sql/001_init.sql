CREATE TABLE IF NOT EXISTS metrics.ingest_files (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    filename TEXT NOT NULL,
    sha256 CHAR(64) NOT NULL UNIQUE,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS metrics.body_composition (
    id BIGSERIAL PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES metrics.ingest_files(id),
    measured_at TIMESTAMPTZ NOT NULL UNIQUE,
    source_device TEXT,
    weight_kg NUMERIC(5,2) NOT NULL,
    impedance_250khz NUMERIC(7,2),
    impedance_50khz NUMERIC(7,2)
);
