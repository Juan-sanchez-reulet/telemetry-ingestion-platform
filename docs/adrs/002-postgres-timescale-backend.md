# ADR 002: PostgreSQL + TimescaleDB como backend de persistencia

## Estado
Aceptado

## Contexto
Los eventos sincronizados desde el edge son, por naturaleza, series temporales — cada fila tiene un `timestamp` y las consultas más frecuentes serán por rango de tiempo y por dispositivo (ej. "todos los eventos de `rover-01` entre las 14:00 y las 15:00"). Se necesitaba una base de datos que tratara esto como ciudadano de primera clase, no como un añadido sobre un modelo relacional genérico.

## Decisión
Usar PostgreSQL con la extensión TimescaleDB, convirtiendo la tabla `events` en una **hypertable** particionada automáticamente por la columna `timestamp`.

## Alternativas consideradas

**MongoDB**
Descartado: sin garantías transaccionales tan maduras como Postgres para el patrón UPSERT que la idempotencia exige, y sin optimización nativa para consultas por rango de tiempo comparable a una hypertable.

**InfluxDB**
Descartado: motor especializado solo en series temporales, sin el modelo relacional completo que se necesita para tablas auxiliares como `devices` y `audit_log`, que sí requieren JOINs y relaciones normales.

**Postgres puro, sin Timescale**
Descartado: a medida que la tabla `events` crece a millones de filas, las consultas por rango de tiempo revisarían potencialmente la tabla entera. Timescale particiona en "chunks" por debajo de forma transparente, acotando la búsqueda al rango relevante sin que el código de la aplicación lo sepa.

## Aprendizaje real durante la implementación

Al diseñar el schema, se asumió inicialmente que `event_id` (UUID) podría ser la clave primaria por sí solo, igual que en SQLite. Esto resultó ser **incorrecto para una hypertable**: Timescale exige que la clave primaria incluya la columna de partición (`timestamp`), porque de otro modo Postgres tendría que revisar todos los chunks para garantizar unicidad — destruyendo la eficiencia que la partición por tiempo ofrece.

La corrección aplicada fue una clave primaria compuesta: `PRIMARY KEY (event_id, timestamp)`. Esto introduce un matiz importante que quedó identificado durante el diseño: la garantía de unicidad de `event_id` pasa a ser, técnicamente, "único para ese timestamp" y no "único absoluto en toda la tabla" — en teoría, dos filas podrían compartir `event_id` con `timestamp` distintos. En la práctica esto no ocurre porque un `event_id` se genera una única vez con su timestamp fijo en el momento de creación del evento, pero es una sutileza a tener presente: el `UPSERT` de idempotencia debe hacer `ON CONFLICT (event_id, timestamp)`, no `ON CONFLICT (event_id)` solo, o la protección de duplicados quedaría incompleta.

## Consecuencias

**Positivas:**
- Consultas por rango de tiempo eficientes de forma nativa, sin optimización manual
- Índice automático creado por Timescale sobre la columna de partición (`timestamp DESC`), sin configuración adicional
- Sigue siendo SQL relacional completo — permite JOINs con `devices` y `audit_log` sin fricción
- `percentile_cont`, `LAG()` y otras funciones de ventana nativas de Postgres se usan directamente para las métricas de observabilidad (p50/p95, gaps), sin necesitar herramientas externas

**Negativas / limitaciones conocidas:**
- La clave primaria compuesta es una decisión que hay que explicar y defender explícitamente — no es la primera intuición de alguien acostumbrado a claves primarias simples
- Sin *continuous aggregates* de Timescale aprovechados todavía para pre-agregar métricas — cada consulta a `/metrics` recalcula desde los datos crudos (ver deuda técnica en el PRD)