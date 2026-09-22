-- Schema de la tabla principal de telemetría (Postgres + TimescaleDB)
-- Ejecutar contra el contenedor `telemetry_db` levantado por docker-compose.yml

CREATE TABLE IF NOT EXISTS events (
    event_id UUID NOT NULL,
    device_id TEXT NOT NULL,
    sequence_number INTEGER NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    signal_type TEXT NOT NULL,
    source_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 1,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, timestamp)
);
CREATE TABLE IF NOT EXISTS devices (
    device_id TEXT PRIMARY KEY,
    api_key_hash TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Migración idempotente: las API keys se guardan hasheadas (SHA-256),
-- nunca en texto plano. Instalaciones creadas antes de este cambio tenían
-- una columna `api_key` en texto plano; esto la migra a `api_key_hash` sin
-- afectar instalaciones nuevas (donde `api_key` nunca existió).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'devices' AND column_name = 'api_key'
    ) THEN
        ALTER TABLE devices ADD COLUMN IF NOT EXISTS api_key_hash TEXT;
        UPDATE devices SET api_key_hash = encode(sha256(api_key::bytea), 'hex') WHERE api_key_hash IS NULL;
        ALTER TABLE devices ALTER COLUMN api_key_hash SET NOT NULL;
        ALTER TABLE devices DROP COLUMN api_key;
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'devices_api_key_hash_key') THEN
            ALTER TABLE devices ADD CONSTRAINT devices_api_key_hash_key UNIQUE (api_key_hash);
        END IF;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS audit_log (
    id SERIAL PRIMARY KEY,
    device_id TEXT,
    action TEXT NOT NULL,
    result TEXT NOT NULL,
    detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE events ADD COLUMN IF NOT EXISTS retry_count_al_llegar INTEGER NOT NULL DEFAULT 0;
-- Convierte la tabla en hypertable de Timescale, particionada por tiempo.
-- La clave primaria debe incluir la columna de partición (timestamp),
-- por eso event_id no puede ser PK por sí solo en una hypertable.
SELECT create_hypertable('events', 'timestamp', if_not_exists => TRUE);

