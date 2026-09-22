# ADR 001: SQLite como cola local durable en el edge

## Estado
Aceptado

## Contexto
El collector edge genera `TelemetryEvent` que deben sobrevivir desconexiones de red, crashes del proceso, y reinicios — sin perder datos — antes de sincronizarse con el backend. Se necesitaba un mecanismo de persistencia local con garantías transaccionales.

## Decisión
Usar SQLite como almacenamiento local durable (`LocalQueue`), con una tabla `events` que rastrea el ciclo de vida de cada evento mediante los estados `pending` y `failed`.

## Alternativas consideradas

**Archivo plano (JSON/CSV) escrito directamente a disco**
Descartado: sin atomicidad. Si el proceso muere a mitad de una escritura, el archivo puede corromperse parcialmente, sin forma de recuperar un estado consistente.

**Redis**
Descartado: requiere persistencia configurada aparte (RDB/AOF) para no perder datos en un reinicio del propio Redis, y añade un proceso servidor adicional que un dispositivo edge con recursos limitados no necesita.

**Cola en memoria (lista/deque de Python)**
Descartado de raíz: no sobrevive un crash del proceso bajo ninguna circunstancia — viola directamente el requisito central de "persistencia antes del ACK".

## Consecuencias

**Positivas:**
- Transaccional (ACID) de fábrica, sin configuración adicional
- Cero dependencias externas — viene en la librería estándar de Python (`sqlite3`)
- Un solo archivo, fácil de inspeccionar, respaldar o transportar
- Funciona igual de bien en un dispositivo con recursos limitados que en una máquina de desarrollo

**Negativas / limitaciones conocidas:**
- Sin política explícita ante disco lleno más allá de una excepción controlada (`sqlite3.OperationalError`) — no hay estrategia de purga automática de eventos antiguos
- Rendimiento de escritura concurrente limitado comparado con un servidor de base de datos dedicado — aceptable a la escala de un solo dispositivo generando su propia telemetría, no diseñado para múltiples procesos escribiendo al mismo archivo simultáneamente
