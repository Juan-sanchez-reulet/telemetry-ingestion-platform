# 008: Redpanda y sobrecarga

**Problema.** Un pico de tráfico o una caída de Postgres llegaba directamente a los dispositivos.

**Decisión**
1. La API publica en Redpanda y responde `202` cuando el evento está en disco. Puede tardar un poco en poder consultarse.
2. El consumidor guarda primero en Postgres y después confirma a Redpanda. Si muere en medio, el lote se repite y los repetidos se descartan.
3. Hay 12 particiones, repartidas por dispositivo. Eso conserva el orden y permite hasta 12 consumidores.
4. Con más de 5 millones de eventos pendientes, la API responde `503` y los eventos esperan en cada dispositivo. Vuelve a aceptar al bajar del 80 %.
5. Lo que Postgres no admite se guarda aparte, en `telemetry.events.dlq`.
6. La API recuerda las claves válidas 30 segundos, y hasta 10 minutos si Postgres no responde.

**Resultado**, con 32 clientes y dos consumidores ([datos](../../benchmarks/resultados/sesion3.json)):

| Copias de la API | Versión | Aceptados/s | Guardados/s |
|---|---|---|---|
| 1 | Sin Redpanda | 28.267 | 28.267 |
| 1 | Con Redpanda | 31.167 | 28.828 |
| 4 | Sin Redpanda | 43.256 | 43.256 |
| 4 | Con Redpanda | 55.077 | 31.538 |

Redpanda no hace el sistema más rápido: sirve para aguantar picos y caídas. Para guardar más hay que añadir consumidores ([datos](../../benchmarks/resultados/consumidor.json)):

| Consumidores | Eventos/s |
|---|---|
| 1 | 26.739 |
| 2 | 46.360 |
| 4 | 65.811 |
| 4, con la mitad del tráfico en un dispositivo | 38.831 |

Son medianas de tres pruebas. Una de las de cuatro consumidores bajó a 18.767 y no se sabe por qué; no se repitió en siete pruebas más.

**Alternativas**
- Responder después de guardar en Postgres: cada caída de la base de datos llegaría a los dispositivos.
- Repartir por evento: reparte mejor la carga, pero pierde el orden.
- El «exactly-once» de Kafka: no cubre el guardado en Postgres.

**Límites**
- Hay un solo nodo: aguanta que muera el proceso, no que se pierda el disco.
- Los eventos caducan a los 7 días aunque nadie los haya guardado.
- Redpanda no tiene contraseña ni TLS. Solo escucha en el propio ordenador.
- Una clave anulada sigue valiendo hasta 30 segundos, o hasta 10 minutos con Postgres caído.
