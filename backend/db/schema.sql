-- Schema de Postgres + TimescaleDB. Idempotente: crea una instalación nueva o
-- migra una existente. Se aplica con `python -m backend.admin preparar`, que
-- además crea la contraseña del rol de la API.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Tablas ---------------------------------------------------------------------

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
    PRIMARY KEY (device_id, event_id, timestamp)
);
ALTER TABLE events ADD COLUMN IF NOT EXISTS retry_count_al_llegar INTEGER NOT NULL DEFAULT 0;

-- Convierte la tabla en hypertable de Timescale, particionada por tiempo. Todo
-- índice único debe incluir la columna de partición: por eso la unicidad real
-- de (device_id, event_id) no puede vivir aquí y está en `event_ids`.
SELECT create_hypertable('events', 'timestamp', if_not_exists => TRUE);

-- Identificadores ya vistos (ADR 007). Tabla normal, sin particionar.
-- content_hash distingue un reenvío (mismo contenido) de un identificador
-- reutilizado para otro evento. Es NULL en los eventos anteriores a esta tabla.
CREATE TABLE IF NOT EXISTS event_ids (
    device_id TEXT NOT NULL,
    event_id UUID NOT NULL,
    content_hash BYTEA,
    PRIMARY KEY (device_id, event_id)
);

CREATE TABLE IF NOT EXISTS devices (
    device_id TEXT PRIMARY KEY,
    api_key_hash TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Personas o servicios que pueden leer los datos de todos los dispositivos.
CREATE TABLE IF NOT EXISTS operadores (
    nombre TEXT PRIMARY KEY,
    api_key_hash TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit_log (
    id SERIAL PRIMARY KEY,
    device_id TEXT,
    action TEXT NOT NULL,
    result TEXT NOT NULL,
    detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Migraciones de instalaciones anteriores --------------------------------------

DO $$
BEGIN
    -- API keys en texto plano → hash SHA-256.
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

    -- Clave (event_id, timestamp) → (device_id, event_id, timestamp). Sin el
    -- device, un dispositivo podría ocupar el identificador de otro.
    IF (SELECT array_length(conkey, 1) FROM pg_constraint
        WHERE conrelid = 'events'::regclass AND contype = 'p') = 2 THEN
        ALTER TABLE events DROP CONSTRAINT events_pkey;
        ALTER TABLE events ADD PRIMARY KEY (device_id, event_id, timestamp);
        INSERT INTO event_ids (device_id, event_id)
            SELECT DISTINCT device_id, event_id FROM events
            ON CONFLICT DO NOTHING;
    END IF;

    -- Roles: la API nunca se conecta como dueña de las tablas ni como superusuario.
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'atlas_lector') THEN
        CREATE ROLE atlas_lector NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'atlas_api') THEN
        CREATE ROLE atlas_api LOGIN;
    END IF;
END $$;

-- Permisos -------------------------------------------------------------------

-- NOINHERIT: atlas_api puede pasar a atlas_lector con SET LOCAL ROLE, pero no
-- recibe sus permisos ni sus políticas mientras no lo pida.
ALTER ROLE atlas_api NOINHERIT NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
GRANT atlas_lector TO atlas_api;

GRANT SELECT, INSERT ON events, event_ids, audit_log TO atlas_api;
GRANT USAGE ON SEQUENCE audit_log_id_seq TO atlas_api;
GRANT SELECT ON events, audit_log TO atlas_lector;

-- Autenticar ocurre antes de conocer la identidad, así que no puede depender de
-- RLS. La API no lee `devices` ni `operadores`: solo pregunta por un hash.
CREATE OR REPLACE FUNCTION autenticar(hash TEXT) RETURNS TABLE (rol TEXT, id TEXT)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public, pg_temp AS $$
    SELECT 'dispositivo', device_id FROM devices WHERE api_key_hash = hash
    UNION ALL
    SELECT 'operador', nombre FROM operadores WHERE api_key_hash = hash
    LIMIT 1
$$;
REVOKE ALL ON FUNCTION autenticar(TEXT) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION autenticar(TEXT) TO atlas_api;

-- Aislamiento por dispositivo (RLS) ----------------------------------------------

-- NULL si no hay identidad: ninguna comparación es verdadera y se deniega todo.
-- Tras un SET LOCAL, Postgres deja la variable en '' y no en NULL.
CREATE OR REPLACE FUNCTION dispositivo_actual() RETURNS TEXT
LANGUAGE sql STABLE AS $$ SELECT NULLIF(current_setting('app.device_id', true), '') $$;

ALTER TABLE events ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_ids ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE events FORCE ROW LEVEL SECURITY;
ALTER TABLE event_ids FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_log FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS propio ON events;
CREATE POLICY propio ON events TO atlas_api
    USING (device_id = (SELECT dispositivo_actual()))
    WITH CHECK (device_id = (SELECT dispositivo_actual()));

DROP POLICY IF EXISTS propio ON event_ids;
CREATE POLICY propio ON event_ids TO atlas_api
    USING (device_id = (SELECT dispositivo_actual()))
    WITH CHECK (device_id = (SELECT dispositivo_actual()));

DROP POLICY IF EXISTS propio ON audit_log;
CREATE POLICY propio ON audit_log FOR SELECT TO atlas_api
    USING (device_id = (SELECT dispositivo_actual()));

-- Un intento con clave inválida se audita sin device_id.
DROP POLICY IF EXISTS escribir ON audit_log;
CREATE POLICY escribir ON audit_log FOR INSERT TO atlas_api
    WITH CHECK (device_id IS NULL OR device_id = (SELECT dispositivo_actual()));

DROP POLICY IF EXISTS lector ON events;
CREATE POLICY lector ON events FOR SELECT TO atlas_lector USING (true);
DROP POLICY IF EXISTS lector ON audit_log;
CREATE POLICY lector ON audit_log FOR SELECT TO atlas_lector USING (true);
