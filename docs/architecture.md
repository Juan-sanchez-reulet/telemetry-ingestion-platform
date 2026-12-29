# Arquitectura

```
dispositivo ──► API ──► Redpanda ──► consumidores ──► Postgres ◄── analizador
(cola SQLite)                        (de 1 a 12)         │
                                                         └──► API ──► panel
```

## Recorrido de un evento

1. El dispositivo crea el evento y lo guarda en SQLite antes de enviarlo.
2. `SyncWorker` lo envía por lotes a la API, con la clave del dispositivo. Si falla la red o el servidor, espera cada vez más antes de reintentar, hasta una hora.
3. La API comprueba la clave, valida cada evento y lo publica en Redpanda. Responde `202` cuando está en disco.
4. Un consumidor guarda los eventos en Postgres por lotes y después confirma a Redpanda que ya los tiene.
5. El analizador espera a que un viaje esté completo, lo compara con su simulación y guarda el resultado y los avisos.
6. El panel muestra los viajes, los avisos y el estado de cada componente.

El simulador es otro dispositivo más: envía sus datos por el mismo camino que un coche real.

## Garantías

| Garantía | Cómo se consigue |
|---|---|
| Lo que está sin enviar sobrevive a un reinicio del dispositivo | SQLite guarda antes de enviar |
| Lo aceptado sobrevive a la caída de un proceso | Redpanda escribe en disco antes del `202`, y el consumidor confirma después de guardar |
| Un reenvío no se guarda dos veces | `(device_id, event_id)` es único |
| Los eventos de un dispositivo llegan en orden | Van siempre a la misma partición |
| Se nota si falta un evento | `sequence_number` deja un hueco |
| Un evento inválido no bloquea a los demás | Se rechaza o se aparta solo ese |
| Un dispositivo solo ve sus datos | Lo impone Postgres con RLS |
| La sobrecarga está limitada | 60 peticiones por minuto y 500 eventos por lote; con demasiado atraso, `503` |

Lo que no cubren está en las [limitaciones](informe.md#limitaciones).

## Decisiones

| | |
|---|---|
| [001](adrs/001-sqlite-cola-local.md) | SQLite en el dispositivo |
| [002](adrs/002-postgres-timescale-backend.md) | Postgres con TimescaleDB |
| [003](adrs/003-at-least-once-indempotencia.md) | Reintentar y descartar repetidos |
| [004](adrs/004-rest-transporte.md) | HTTP entre el dispositivo y la API |
| [005](adrs/005-backoff-exponencial-calculado.md) | Espera entre reintentos |
| [006](adrs/006-pool-y-commit-por-lote.md) | Pool de conexiones y una transacción por lote |
| [007](adrs/007-identidad-idempotencia-y-rls.md) | Identidad, duplicados y permisos |
| [008](adrs/008-redpanda-y-contrapresion.md) | Redpanda y sobrecarga |
| [009](adrs/009-coche-real-y-simulado.md) | Coche real frente a simulado |
| [010](adrs/010-anomalias-y-panel.md) | Avisos y panel |
| [011](adrs/011-salud-de-los-procesos.md) | Estado de los componentes |
