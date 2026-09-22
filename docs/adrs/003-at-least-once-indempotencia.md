# ADR 003: Semántica at-least-once con idempotencia (no exactly-once)

## Estado
Aceptado

## Contexto
En un sistema distribuido con red poco fiable, hay que decidir explícitamente qué pasa cuando el edge envía un evento y no recibe confirmación a tiempo (timeout, crash a mitad de la espera de respuesta): ¿se reenvía asumiendo que no llegó, arriesgando un duplicado? ¿o se asume que sí llegó, arriesgando perder el dato?

## Decisión
Adoptar semántica **at-least-once**: el edge reintenta ante cualquier duda, aceptando que un evento pueda llegar más de una vez al backend. La duplicación resultante se neutraliza con **idempotencia**: cada evento lleva un `event_id` (UUID) único, y el backend usa `INSERT ... ON CONFLICT DO NOTHING` para que un reenvío del mismo evento nunca produzca una segunda fila.

**Exactly-once se descarta explícitamente como objetivo** — no por limitación de esta implementación, sino porque no existe de forma fiable en sistemas distribuidos reales: garantizar que un mensaje se entregue "ni una vez de menos ni una vez de más" exigiría coordinación transaccional entre el emisor y el receptor que ninguna red no fiable puede sostener sin sacrificios inaceptables de disponibilidad.

## Alternativas consideradas

**At-most-once** (enviar una vez, no reintentar nunca)
Descartado de raíz: viola el objetivo central del proyecto de no perder datos ante desconexiones. Un timeout legítimo (el evento sí llegó, pero la respuesta se perdió) resultaría en pérdida permanente del dato.

**Exactly-once real**
Descartado por ser, en la práctica, una promesa de marketing más que una garantía técnica alcanzable en un sistema HTTP con reintentos sobre red no confiable.

## Dos aprendizajes reales sobre cómo se logra la idempotencia, no solo la decisión de tenerla

**1. `event_id` y `sequence_number` no son redundantes, aunque lo parezcan al principio.** Al diseñar `TelemetryEvent`, surgió la pregunta de por qué el evento necesita ambos campos si "ya tiene un identificador único". La distinción real: `event_id` (UUID) resuelve **duplicación** — identidad absoluta, sirve para decir "este evento exacto ya lo vi, no lo dupliques". `sequence_number` resuelve **orden y detección de pérdida** — es local a cada dispositivo y permite detectar huecos (gaps) que un UUID, al ser aleatorio, nunca podría revelar. Son dos problemas distintos que requieren dos mecanismos distintos.

**2. La idempotencia no requiere sincronizar el reintento con el estado exacto del envío previo.** Se consideró en algún momento si el edge necesitaba un estado intermedio `sending` (evento en vuelo, esperando respuesta) para detectar precisamente el caso "el proceso murió justo entre enviar y recibir el ACK". Se concluyó que no es necesario: el UPSERT del backend ya absorbe ese caso — si el proceso muere en ese instante y al reiniciar reintenta el mismo evento, el backend simplemente confirma que ya existía y no lo duplica. Añadir `sending` mejoraría la observabilidad forense (saber qué eventos quedaron en un limbo sospechoso) pero no es necesario para la corrección de la idempotencia en sí — se documentó como mejora futura, no como requisito.

## Consecuencias

**Positivas:**
- El sistema tolera timeouts, crashes a mitad de sincronización, y reintentos agresivos sin arriesgar duplicados persistidos
- La lógica de reintento en el edge puede ser simple y agresiva (reintentar ante cualquier duda) sin preocuparse por las consecuencias de un posible reenvío

**Negativas / limitaciones conocidas:**
- El backend puede recibir el mismo evento más de una vez por la red — esto es esperado y absorbido por diseño, no un fallo, pero implica que cualquier futura lógica de negocio sobre "eventos recibidos" debe considerar la deduplicación, no asumir que cada request es un evento nuevo
- Sin el estado `sending`, no hay forma directa de distinguir en logs "evento reenviado por timeout" de "evento enviado por primera vez tras un fallo previo" — sería necesario para debugging forense fino, documentado como mejora no implementada

