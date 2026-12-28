# ADR 006: Pool acotado de conexiones y un commit por lote

## Estado
Aceptado. La clave de idempotencia, abierta al final de este documento, se resolvió en el [ADR 007](007-identidad-idempotencia-y-rls.md).

## Contexto
Cada `POST /events/batch` abría tres conexiones a Postgres (validar la clave, insertar y auditar) y hacía un commit por evento. Al pasar de 1 a 4 instancias de la API, el rendimiento apenas cambiaba, y con 32 clientes simultáneos aparecían errores 500.

## Decisión

1. **Pool fijo por instancia** (`DB_POOL_SIZE`, 10 por defecto). El presupuesto global es instancias × tamaño, y debe quedar por debajo de `max_connections` (100) con margen para administración y para los procesos de Timescale.
2. **Espera limitada** (`DB_POOL_TIMEOUT_MS`, 500 ms). Si no se libera una conexión, la API responde `503` con `Retry-After`. El edge lo trata como transitorio y reintenta.
3. **Validar antes de pedir la conexión.** Validar es trabajo de CPU y no debe ocupar el pool. Un evento inválido se rechaza sin afectar al resto.
4. **Una transacción por lote**, con un solo `INSERT`. Si Postgres rechaza algo que pasó la validación (por ejemplo, un carácter NUL en el payload), se vuelve a un savepoint y se inserta evento por evento.
5. **La auditoría va en la misma transacción** que los datos que describe.
6. **Jitter en el backoff del edge**, para que los dispositivos no vuelvan todos a la vez.

## Casos límite que condicionaron el diseño

- **Interbloqueo entre reintentos.** Si el edge reenvía un lote mientras el original sigue en curso, dos transacciones compiten por las mismas claves. Las filas se insertan siempre ordenadas por `event_id` para que ambas las bloqueen en el mismo orden.
- **Postgres se reinicia.** Todas las conexiones del pool mueren a la vez. El primer fallo invalida las demás, en lugar de provocar un error por cada una.
- **El jitter se recalcula en cada lectura.** El backoff se deriva al leer (ADR 005), así que un valor aleatorio nuevo cada vez acabaría adelantando el reintento. Sale de un hash de `device_id` y `retry_count`.
- **`rejected` no es transitorio.** Antes el edge reintentaba sin fin un evento inválido. Ahora lo conserva como `permanently_failed`. Los fallos de infraestructura llegan siempre como `503`.

## Alternativas consideradas

- **PgBouncer.** Centraliza el presupuesto de conexiones entre instancias. Se aplaza: con pocas instancias, el pool interno basta. En modo transacción exige usar `SET LOCAL` en vez de `SET`, y habría que mover `statement_timeout`, que hoy se envía como opción de conexión.
- **Savepoint por evento siempre.** Más simple, pero añade idas y vueltas a cada evento para cubrir un caso raro.
- **Rechazar el lote entero si un evento falla.** Los eventos son independientes, y un solo evento corrupto bloquearía la cola del dispositivo.

## Limitaciones conocidas

- El límite de 500 ms cubre la espera por una conexión, no la espera total. FastAPI atiende los endpoints síncronos con un número limitado de hilos, y las peticiones que no consiguen hilo esperan antes de llegar al pool, sin tiempo máximo.
- El pool es por proceso: nada impide superar el presupuesto si se arrancan demasiadas instancias.

## Pendiente entonces: clave de idempotencia (ver ADR 007)

La clave actual es `(event_id, timestamp)`. TimescaleDB no admite `UNIQUE (device_id, event_id)` en la hypertable, porque todo índice único debe incluir la columna de partición. Un mismo `event_id` con otra fecha se guardaría dos veces.

## Resultados

Mediana de tres pruebas de 10 segundos por caso, alternando versiones. Datos completos en [`sesion1.json`](../../benchmarks/resultados/sesion1.json). "Antes" es el commit `9ec0383`.

| Instancias | Clientes | Eventos por lote | Antes (eventos/s) | Después (eventos/s) | p95 antes | p95 después |
|---|---|---|---|---|---|---|
| 1 | 32 | 1 | 125 | 1.375 | 340 ms | 48 ms |
| 1 | 8 | 50 | 2.775 | 35.954 | 160 ms | 15 ms |
| 1 | 32 | 50 | 4.193 | 34.099 | 444 ms | 93 ms |
| 2 | 32 | 50 | 4.106 | 49.475 | 481 ms | 44 ms |
| 4 | 32 | 50 | 3.858 | 55.288 | 498 ms | 41 ms |

Generador, API y base de datos comparten un portátil (Apple M4, Postgres en Docker Desktop), con eventos pequeños. Las cifras sirven para comparar versiones, no para predecir producción. Pasar de 2 a 4 instancias aporta poco; con todo en una sola máquina, esta prueba no permite saber si el límite es Postgres o el propio equipo.
