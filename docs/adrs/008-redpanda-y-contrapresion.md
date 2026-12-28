# ADR 008: Redpanda entre la API y Postgres, y contrapresión

## Estado
Aceptado. Cambia cuándo se confirma un evento (ADR 006) y qué hace el edge ante un 401 (ADR 005).

## Contexto
La API confirmaba cada batch después del commit en Postgres. Un pico de tráfico o una caída de la base de datos llegaba directamente a los dispositivos en forma de `503`.

## Decisión

1. **La API publica y responde `202`** cuando Redpanda tiene los eventos en disco (`acks=all`, `write.caching=false`). `accepted` significa que el evento no se perderá, no que ya se pueda consultar.
2. **Un proceso consumidor guarda en Postgres.** Primero el commit, después el offset. Morir entre ambos repite el lote, y la idempotencia del ADR 007 lo absorbe.
3. **`device_id` es la clave de partición** (12 particiones). Conserva el orden de llegada de cada dispositivo. En el edge, los eventos nuevos no adelantan a uno que espera su reintento.
4. **Contrapresión por atraso.** Con más de `BACKLOG_MAX_EVENTS` (5 millones) sin procesar, la API responde `503` y los eventos esperan en el disco de cada edge. Vuelve a aceptar al bajar del 80 %, para no abrir y cerrar continuamente.
5. **Nada aceptado se descarta en silencio.** Lo que Postgres no admite se copia entero, sin caducidad, a `telemetry.events.dlq`, y queda en `audit_log`.
6. **Un 401 o 403 pausa el edge** sin tocar los eventos. Antes de enviar con una clave nueva, `GET /identity` comprueba que es la de ese dispositivo; al corregirla, los envíos se reanudan solos.
7. **Las claves válidas se recuerdan 30 segundos** en cada instancia, y hasta 10 minutos si Postgres no responde. Sin esto, la ingesta seguiría dependiendo de Postgres en cada petición.
8. **La API pierde el permiso de escritura.** Solo el rol `atlas_consumidor` inserta eventos.

## Casos límite

| Caso | Qué ocurre |
|---|---|
| La API muere después de publicar y antes de responder | El edge reenvía; el consumidor reconoce los duplicados |
| Redpanda no confirma en 5 segundos | `503`. Algunos eventos pueden haberse guardado: el reenvío es inocuo |
| Postgres caído | La API sigue aceptando a los dispositivos conocidos; el consumidor reintenta el mismo lote, sin saltárselo |
| Mensaje ilegible | Se aparta y el consumidor continúa: un mensaje no bloquea la partición |
| Mismo `event_id` con otro contenido | Antes el edge recibía `rejected`. Ahora ya tiene su `202`, así que se aparta y se audita |
| Un valor que Postgres no admite (NUL, NaN, fecha absurda) | Se rechaza en la API, mientras aún se puede avisar al edge |
| Clave válida, pero de otro dispositivo | El edge pausa. Sin esa comprobación, el backend rechazaría todos sus eventos de forma permanente |
| Clave revocada | Sigue valiendo hasta 30 segundos, o hasta 10 minutos con Postgres caído |

## Sobrecarga: un minuto y una hora

Con 40.000 eventos/s de entrada y 10.000 de salida, el atraso crece 30.000 por segundo.

- **Un minuto:** 1,8 millones de eventos. Redpanda los absorbe y nadie lo nota, salvo por el retraso.
- **Una hora:** serían 108 millones, pero a los 2 minutos y 47 segundos se alcanza el máximo y la API empieza a rechazar. El límite no arregla la falta de capacidad: traslada la espera al disco de los dispositivos. La solución es añadir consumidores.

En disco se midieron unos 100 bytes por evento (pequeños, comprimidos con lz4): el máximo ocupa cerca de 0,5 GB.

## Medidas

Apple M4, 10 núcleos, Docker Desktop, todo en la misma máquina. Lotes de 50 eventos, 32 clientes, dos consumidores; mediana de tres pruebas de 4 segundos. [`sesion3.json`](../../benchmarks/resultados/sesion3.json)

| Instancias de la API | Versión | Aceptados/s | Guardados/s | p95 |
|---|---|---|---|---|
| 1 | Directo a Postgres | 28.267 | 28.267 | 113 ms |
| 1 | Con Redpanda | 31.167 | 28.828 | 56 ms |
| 4 | Directo a Postgres | 43.256 | 43.256 | 49 ms |
| 4 | Con Redpanda | 55.077 | 31.538 | 31 ms |

Redpanda **no hace más rápido el sistema**: con cuatro instancias acepta un 27 % más, pero guarda un 27 % menos, porque la API, Redpanda, los consumidores, Postgres y el generador de carga compiten por la misma CPU.

Frente al código original (`9ec0383`), contando solo eventos ya guardados en Postgres, con la misma carga y dos consumidores. [`original_vs_sesion3.json`](../../benchmarks/resultados/original_vs_sesion3.json)

| Instancias | Clientes | Original, guardados/s | Actual, guardados/s | Mejora |
|---|---|---|---|---|
| 1 | 8 | 2.680 | 26.269 | 9,8× |
| 1 | 32 | 4.092 | 29.042 | 7,1× |
| 2 | 32 | 4.265 | 33.660 | 7,9× |
| 4 | 32 | 4.362 | 30.500 | 7,0× |

Consumidores vaciando 150.000 eventos acumulados, sin otra carga. [`consumidor.json`](../../benchmarks/resultados/consumidor.json)

| Consumidores | Eventos/s, mediana [mín-máx] |
|---|---|
| 1 | 26.739 [25.229-26.821] |
| 2 | 46.360 [45.184-47.210] |
| 4 | 65.811 [18.767-84.496] |
| 4, con la mitad del tráfico en un solo dispositivo | 38.831 [38.229-38.916] |

La medida de 18.767 no se repitió en siete pruebas adicionales con cuatro consumidores (78.153-86.693) y su causa no se ha determinado.

A 2.000 eventos/s, el retraso entre aceptar y guardar es de 130 ms (p50) y 194 ms (p99).

**Caídas:** 49 terminaciones forzadas (18 de la API, 6 de consumidores, 3 de Redpanda, 2 de Postgres, 20 del edge). 3.830 eventos enviados, 3.830 guardados, ninguno duplicado, 1.470 reenvíos absorbidos. El script de aquella prueba no está en el repositorio.

Para repetirla en pequeño, `python demo.py --caidas` mata una vez cada componente con un viaje en marcha y compara lo que guardó el dispositivo con lo que llegó a Postgres. Resultado: 860 eventos enviados, 860 guardados, ninguno duplicado.

## Limitaciones

- **Un solo nodo de Redpanda.** Tolera que muera el proceso, no que se pierda el disco. Harían falta tres nodos y `replication.factor=3`.
- **Sin autenticación ni TLS** en Redpanda: solo escucha en `127.0.0.1`.
- **Los eventos caducan a los 7 días** aunque no se hayan consumido. La API lo registra como error, pero no lo impide.
- **Dispositivo caliente:** su partición tiene como techo un consumidor. El rate limit por clave (60 batches/min de hasta 500 eventos, por instancia de la API) lo acota a 500 eventos/s por instancia.
- **Ampliar particiones** cambia la que corresponde a cada dispositivo y rompe su orden durante la transición. Por eso son 12 desde el principio.

## Alternativas descartadas

- **Confirmar después de Postgres:** el evento se podría consultar al instante, pero cada caída de la base de datos llegaría a los dispositivos.
- **Partición por `event_id`:** reparte mejor la carga, pero pierde el orden.
- **Escribir la DLQ solo en Postgres:** es justo donde falló el evento.
- **Exactly-once de Kafka:** cubre de Kafka a Kafka, no el commit en Postgres. La idempotencia ya resuelve ese tramo.
