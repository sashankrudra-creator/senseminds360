-- SenseMinds 360 GCB-4 Gas Monitoring — PostgreSQL v1 Schema
-- Three local tables: gas.device, gas.reading, gas.processing_batch

CREATE SCHEMA IF NOT EXISTS gas;

-- 1. gas.device — which sensor sent it
CREATE TABLE IF NOT EXISTS gas.device (
    device_id  UUID PRIMARY KEY,
    site_code  TEXT NOT NULL,
    plant_tag  TEXT NOT NULL,
    gas_code   TEXT NOT NULL,
    unit_code  TEXT NOT NULL,
    enabled    BOOLEAN NOT NULL DEFAULT TRUE
);

-- Allow one enabled record per site and tag.
CREATE UNIQUE INDEX IF NOT EXISTS uq_gas_device_active_site_tag
    ON gas.device (site_code, plant_tag)
    WHERE enabled = TRUE;

-- 2. gas.reading — what the sensor reported
CREATE TABLE IF NOT EXISTS gas.reading (
    event_id     UUID PRIMARY KEY,
    device_id    UUID NOT NULL REFERENCES gas.device(device_id),
    slot_at      TIMESTAMPTZ NOT NULL,
    capture_at   TIMESTAMPTZ,
    value        NUMERIC(14, 6),
    quality      TEXT NOT NULL CHECK (quality IN ('VALID', 'FAILED', 'STALE', 'UNVERIFIED')),
    reason_code  TEXT,
    raw_words    INTEGER[],
    CONSTRAINT uq_gas_reading_device_slot UNIQUE (device_id, slot_at),
    CONSTRAINT chk_gas_reading_quality_fields CHECK (
        (quality = 'VALID' AND capture_at IS NOT NULL AND value IS NOT NULL)
        OR (quality <> 'VALID' AND reason_code IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_gas_reading_device_slot
    ON gas.reading (device_id, slot_at DESC);

-- 3. gas.processing_batch — job and result together
CREATE TABLE IF NOT EXISTS gas.processing_batch (
    batch_id           UUID PRIMARY KEY,
    site_code          TEXT NOT NULL,
    window_from        TIMESTAMPTZ NOT NULL,
    window_to          TIMESTAMPTZ NOT NULL,
    input_event_ids    UUID[] NOT NULL,
    processor_version  TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    result             JSONB,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
