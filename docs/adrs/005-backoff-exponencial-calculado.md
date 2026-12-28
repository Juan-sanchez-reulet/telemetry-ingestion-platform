# ADR 005: Backoff exponencial calculado en el momento de lectura, no de escritura

## Estado
Aceptado

## Contexto
Cuando el `SyncWorker` falla al sincronizar un evento (red caída, backend caído), reintentar inmediatamente y sin control desperdicia recursos si el problema subyacente no se ha resuelto, y puede agravar la saturación de un backend que ya está teniendo dificultades. Se necesitaba una estrategia de espera creciente entre reintentos que, además, sobreviviera a un reinicio del propio proceso edge a mitad de sus intentos.

## Decisión
Backoff exponencial (`espera = base_segundos * 2^retry_count`) calculado **en el momento de leer** la cola (`get_pending()`), usando dos columnas persistidas en SQLite: `retry_count` (cuántas veces ha fallado) y `last_attempt_at` (cuándo fue el último intento fallido). No existe un bucle de reintentos en memoria dentro del `SyncWorker` — cada llamada a `sync_once()` simplemente pregunta a la cola "¿qué está listo para intentarse ahora?", y la cola responde comparando el tiempo transcurrido contra el backoff calculado a partir de datos ya guardados en disco.

## Alternativas consideradas

**Reintentos internos en el propio `SyncWorker`**, con un bucle de N intentos y `time.sleep()` entre cada uno, antes de rendirse
Descartado: si el proceso muere a mitad de ese bucle interno, se pierde el progreso de "cuántos intentos llevaba" — al reiniciar, empezaría de cero en su conteo, sin memoria de los intentos previos. El propio usuario propuso este enfoque como intuición inicial razonable; el ajuste aplicado fue notar que ya existía `retry_count` persistido en la tabla, y usarlo como fuente de verdad en lugar de contar solo en memoria.

**Backoff fijo** (esperar siempre el mismo intervalo entre reintentos, sin crecer)
Descartado: no escala con la gravedad del problema — un backend caído por minutos seguiría recibiendo la misma frecuencia de reintentos que un fallo transitorio de un segundo, sin dar tiempo real de recuperación al sistema.

## Aprendizaje real: cuándo calcular vs cuándo registrar

Al decidir si guardar "cuándo fue el último intento" (y calcular el backoff al leer) o guardar directamente "en qué momento futuro le toca reintentar" (y calcular al escribir), el usuario trazó una analogía correcta con un principio de contabilidad: **se registra el hecho cuando ocurre** (el intento fallido, en el momento en que sucede — `last_attempt_at`), y **se deriva el estado cuando se necesita** (¿le toca reintentar? se pregunta en el momento de leer, no se precalcula por adelantado). Esta decisión resultó ser la más limpia: mantiene una única fuente de verdad (el hecho registrado) en vez de dos valores que podrían desincronizarse (el hecho y su derivación futura).

## Consecuencias

**Positivas:**
- El backoff sobrevive cualquier crash del proceso edge en cualquier punto — no depende de estado en memoria
- Una sola fuente de verdad (`retry_count` + `last_attempt_at`) evita inconsistencias entre "lo que se registró" y "lo que se precalculó"
- `mark_failed` y `get_pending` permanecen como operaciones simples e independientes, sin necesitar coordinación entre sí más allá de leer/escribir las mismas columnas

**Negativas / limitaciones conocidas (resueltas — ver Actualización):**
- ~~La fórmula `1 * (2 ** retry_count)` no tiene un límite máximo de espera configurado — con `retry_count` suficientemente alto (ej. 20), la espera calculada superaría los 12 días~~
- ~~`sync_once()` no distingue errores 4xx (ej. API key inválida, que nunca se resuelve reintentando) de errores 5xx (que sí pueden recuperarse con el tiempo)~~

## Actualización

Ambas limitaciones se corrigieron:

- `LocalQueue.MAX_BACKOFF_SECONDS = 3600` acota la espera calculada en `_listo_para_reintento` a un máximo de 1 hora, sin importar cuán alto sea `retry_count` (`tests/unit/test_local_queue.py::test_backoff_tiene_tope_maximo`).
- `SyncWorker` distingue ahora entre fallo transitorio y fallo permanente: los códigos `401`, `403` y `422` (`CODIGOS_FALLO_PERMANENTE`) marcan los eventos como `permanently_failed` — un estado terminal que `get_pending()` nunca vuelve a devolver — en vez de reintentarlos con backoff como si el problema fuera a resolverse solo. Todo lo demás (5xx, timeouts de red, `429`) sigue tratándose como transitorio y se reintenta normalmente (`tests/unit/test_sync_worker.py::test_sync_once_marca_permanently_failed_si_api_key_invalida`).

**Desde el [ADR 008](008-redpanda-y-contrapresion.md)**, un `401` o `403` ya no descarta los eventos: el problema es la credencial, no su contenido. El `SyncWorker` pausa los envíos y los reanuda al corregir la clave. Además, mientras el evento más antiguo espera su reintento, los nuevos esperan con él para conservar el orden.
