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
-- received_at es cuándo lo aceptó la API; persisted_at, cuándo llegó aquí. En dos
-- pasos para que los eventos anteriores queden en NULL y no con la fecha de la migración.
ALTER TABLE events ADD COLUMN IF NOT EXISTS persisted_at TIMESTAMPTZ;
ALTER TABLE events ALTER COLUMN persisted_at SET DEFAULT clock_timestamp();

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

-- Resultado de comparar cada viaje real con su simulación (ADR 010). Una fila por
-- viaje: volver a analizarlo la sustituye.
CREATE TABLE IF NOT EXISTS comparaciones (
    device_id TEXT NOT NULL,
    replay TEXT NOT NULL,
    recording TEXT NOT NULL,
    inicio TIMESTAMPTZ NOT NULL,
    resultado JSONB NOT NULL,
    avisos JSONB NOT NULL,
    datos_hasta TIMESTAMPTZ NOT NULL,  -- persisted_at del último evento incluido
    analizado_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, replay, recording)
);
CREATE INDEX IF NOT EXISTS comparaciones_recientes ON comparaciones (inicio DESC);
CREATE INDEX IF NOT EXISTS viajes_recientes ON events (persisted_at) WHERE signal_type = 'vehicle_dynamics';

-- Último latido de cada proceso (ADR 011). `rol` impide que uno escriba por otro.
CREATE TABLE IF NOT EXISTS procesos (
    componente TEXT NOT NULL,
    instancia TEXT NOT NULL,
    rol NAME NOT NULL DEFAULT current_user,
    cpu_pct REAL,  -- 100 = un núcleo entero
    memoria_mb REAL NOT NULL,
    errores INTEGER,  -- desde que arrancó; NULL si no se cuentan
    ultimo_error TEXT,
    ultimo_error_at TIMESTAMPTZ,
    visto_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (componente, instancia)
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
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'atlas_consumidor') THEN
        CREATE ROLE atlas_consumidor LOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'atlas_analista') THEN
        CREATE ROLE atlas_analista LOGIN;
    END IF;
END $$;

-- Permisos -------------------------------------------------------------------

-- NOINHERIT: atlas_api puede pasar a atlas_lector con SET LOCAL ROLE, pero no
-- recibe sus permisos ni sus políticas mientras no lo pida.
ALTER ROLE atlas_api NOINHERIT NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
GRANT atlas_lector TO atlas_api;

-- La API solo lee, salvo su propio latido. Escribir le corresponde al consumidor, que no atiende a nadie
-- desde la red. REVOKE: en versiones anteriores la API también escribía.
REVOKE ALL ON events, event_ids, audit_log FROM atlas_api;
REVOKE ALL ON SEQUENCE audit_log_id_seq FROM atlas_api;
GRANT SELECT ON events, audit_log TO atlas_api, atlas_lector;

ALTER ROLE atlas_consumidor NOINHERIT NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
GRANT SELECT, INSERT ON events, event_ids TO atlas_consumidor;
GRANT INSERT ON audit_log TO atlas_consumidor;
GRANT USAGE ON SEQUENCE audit_log_id_seq TO atlas_consumidor;

-- El analizador lee los eventos de todos y solo escribe sus conclusiones.
ALTER ROLE atlas_analista NOINHERIT NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
GRANT SELECT ON events TO atlas_analista;
GRANT SELECT, INSERT, UPDATE ON comparaciones TO atlas_analista;
GRANT SELECT ON comparaciones TO atlas_api, atlas_lector;

GRANT SELECT, INSERT, UPDATE, DELETE ON procesos TO atlas_api, atlas_consumidor, atlas_analista;
GRANT SELECT ON procesos TO atlas_lector;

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

-- Cada dispositivo lee lo suyo.
DROP POLICY IF EXISTS propio ON events;
CREATE POLICY propio ON events FOR SELECT TO atlas_api
    USING (device_id = (SELECT dispositivo_actual()));
DROP POLICY IF EXISTS propio ON audit_log;
CREATE POLICY propio ON audit_log FOR SELECT TO atlas_api
    USING (device_id = (SELECT dispositivo_actual()));
DROP POLICY IF EXISTS propio ON event_ids;
DROP POLICY IF EXISTS escribir ON audit_log;

-- Los operadores leen todo.
DROP POLICY IF EXISTS lector ON events;
CREATE POLICY lector ON events FOR SELECT TO atlas_lector USING (true);
DROP POLICY IF EXISTS lector ON audit_log;
CREATE POLICY lector ON audit_log FOR SELECT TO atlas_lector USING (true);

-- El consumidor escribe lo de todos: la identidad ya la fijó la API al publicar.
DROP POLICY IF EXISTS consumidor ON events;
CREATE POLICY consumidor ON events TO atlas_consumidor USING (true) WITH CHECK (true);
DROP POLICY IF EXISTS consumidor ON event_ids;
CREATE POLICY consumidor ON event_ids TO atlas_consumidor USING (true) WITH CHECK (true);
DROP POLICY IF EXISTS consumidor ON audit_log;
CREATE POLICY consumidor ON audit_log FOR INSERT TO atlas_consumidor WITH CHECK (true);

ALTER TABLE comparaciones ENABLE ROW LEVEL SECURITY;
ALTER TABLE comparaciones FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS propio ON comparaciones;
CREATE POLICY propio ON comparaciones FOR SELECT TO atlas_api
    USING (device_id = (SELECT dispositivo_actual()));
DROP POLICY IF EXISTS lector ON comparaciones;
CREATE POLICY lector ON comparaciones FOR SELECT TO atlas_lector USING (true);
DROP POLICY IF EXISTS analista ON comparaciones;
CREATE POLICY analista ON comparaciones TO atlas_analista USING (true) WITH CHECK (true);
DROP POLICY IF EXISTS analista ON events;
CREATE POLICY analista ON events FOR SELECT TO atlas_analista USING (true);

-- Cada proceso ve y escribe solo los latidos de su rol; los operadores leen todos.
ALTER TABLE procesos ENABLE ROW LEVEL SECURITY;
ALTER TABLE procesos FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS propio ON procesos;
CREATE POLICY propio ON procesos TO atlas_api, atlas_consumidor, atlas_analista
    USING (rol = current_user) WITH CHECK (rol = current_user);
DROP POLICY IF EXISTS lector ON procesos;
CREATE POLICY lector ON procesos FOR SELECT TO atlas_lector USING (true);
