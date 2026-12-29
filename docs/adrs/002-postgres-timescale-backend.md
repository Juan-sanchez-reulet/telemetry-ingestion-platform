# 002: Postgres con TimescaleDB

**Problema.** Casi todas las consultas son por dispositivo y rango de fechas, sobre una tabla que crece mucho.

**Decisión.** Postgres con TimescaleDB, que divide la tabla `events` por fecha. Así una consulta solo mira las partes que necesita, y se conservan las transacciones, las relaciones y los permisos de Postgres.

**Alternativas**
- MongoDB: habría que resolver aparte la división por fechas.
- InfluxDB: va bien con series temporales, pero peor con tablas relacionadas como la de dispositivos o la de auditoría.
- Postgres solo: habría que dividir la tabla a mano.

**Límites**
- TimescaleDB obliga a incluir la fecha en toda clave única. Por eso los duplicados se controlan en otra tabla ([007](007-identidad-idempotencia-y-rls.md)).
- `/metrics` calcula todo desde los datos originales en cada consulta.
