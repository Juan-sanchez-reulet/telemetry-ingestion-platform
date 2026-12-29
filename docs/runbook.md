# Runbook de ATLAS

Procedimientos operacionales para diagnosticar y resolver incidentes. Cada procedimiento aquí fue verificado durante el desarrollo, no es teórico.

## Antes de cualquier procedimiento: estado limpio

Muchas pruebas y demos de este proyecto revelaron que archivos `.db` o estado residual de ejecuciones anteriores contaminan diagnósticos. Antes de reproducir cualquier incidente:

```bash
docker compose ps          # confirma qué está corriendo
docker ps -a                # confirma contenedores, incluidos detenidos
rm -f test_queue.db demo_*.db  # limpia bases de datos de prueba locales, si aplica
```

---

## Incidente 1: el backend no responde / red caída

**Síntoma**: `SyncWorker` marca eventos como `failed` con error `Connection refused` o `Timeout` en `last_error`.

**Diagnóstico**:
```bash
docker ps                          # ¿está telemetry_db corriendo?
curl -H "X-Api-Key: <clave-de-un-device-registrado>" http://localhost:8001/metrics # ¿responde el backend?
```

**Qué NO hacer**: no reiniciar el edge. Los eventos ya están persistidos en `LocalQueue` con `status='failed'` y backoff calculado — el sistema se recupera solo en cuanto el backend vuelva.

**Resolución**:
1. Si Postgres está caído: `docker compose up -d`
2. Si Redpanda está caído, `docker compose up -d` también lo arranca. La API responde `503` mientras tanto
3. Si el backend (uvicorn) está caído: `uvicorn backend.main:app --reload --port 8001`
4. Verificar recuperación:
```sql
SELECT status, retry_count, last_error FROM events WHERE status = 'failed';
```
5. Esperar al siguiente ciclo de `sync_once()` (o ejecutarlo manualmente) — los eventos con backoff cumplido se reintentan automáticamente, sin intervención adicional.

**Evidencia de que esto funciona**: demostrado en `demo_red_caida.py` — 3 eventos fallaron con backend apagado, y se sincronizaron correctamente al reactivarlo, sin pérdida.

---

## Incidente 2: queries lentas / backend no responde bajo carga

**Síntoma**: latencia alta en `/metrics`, o el backend parece "colgado".

**Diagnóstico**:
```sql
SELECT pid, now() - query_start AS duracion, query
FROM pg_stat_activity
WHERE state = 'active'
ORDER BY duracion DESC;
```

**Contexto importante**: cada conexión tiene `statement_timeout=5000` (5 segundos) configurado — cualquier query individual que exceda ese tiempo es cancelada automáticamente por Postgres, evitando que el backend se quede esperando indefinidamente. Si ve queries activas por más de 5 segundos en el diagnóstico anterior, algo anómalo está bloqueando esa protección (ej. un lock no liberado).

**Resolución si hay una query bloqueada de verdad**:
```sql
SELECT pg_terminate_backend(<pid>);
```

---

## Incidente 3: proceso edge se reinició / crasheó

**Síntoma**: el collector edge dejó de correr (crash, reinicio de máquina, kill manual).

**Qué comprobar primero**: nada se pierde por diseño. `LocalQueue` persiste en SQLite antes de cualquier intento de sync.

```python
from edge.queue.local_queue import LocalQueue
cola = LocalQueue(db_path="<ruta_real>.db")
print(len(cola.get_pending(limit=1000)))
```

**Resolución**: simplemente reiniciar el proceso edge normalmente (`python3 main.py` o el proceso que orqueste `SensorSource` + `LocalQueue` + `SyncWorker`). Los eventos pendientes de antes del crash se recogen automáticamente en el primer `sync_once()`.

**Evidencia**: `test_recuperacion_tras_crash_simulado` en `tests/integration/test_failure_scenarios.py`.

---

## Incidente 4: eventos rechazados en el backend

**Síntoma**: `SyncWorker` recibe `"status": "rejected"` para algunos eventos.

**Diagnóstico**: revisar el campo `error` en la respuesta, o consultar `audit_log`:
```sql
SELECT device_id, action, result, detail, created_at
FROM audit_log
ORDER BY created_at DESC
LIMIT 20;
```

**Causas conocidas y ya vistas en este proyecto**:
- `timestamp` mal formado (no numérico/no parseable) — el endpoint lo rechaza individualmente sin afectar al resto del batch (ver `test_timestamp_invalido_no_tumba_el_resto_del_batch`)
- Batch excede `MAX_BATCH_SIZE=500` — rechazo completo del batch con `422`, mensaje corto (no refleja el payload completo, corregido explícitamente para no filtrar datos ni desperdiciar ancho de banda)

---

## Incidente 5: `401 API key inválida`

**Diagnóstico**: las API keys se guardan hasheadas (SHA-256), nunca en texto plano — no hay forma de leer la clave real de un device desde la base de datos, ni siquiera para depurar:
```sql
SELECT device_id, api_key_hash FROM devices WHERE device_id = '<device>';
```

**Causas comunes**:
- Dispositivo nunca registrado (recordar: un `INSERT` multi-fila falla completo si una sola fila choca con una clave existente — verificar que todos los dispositivos esperados están realmente en la tabla, no asumirlo)
- Clave rotada o mal copiada en la configuración del edge

El edge conserva los eventos y pausa los envíos (`SyncWorker.motivo_pausa`). Al corregir la clave se reanudan solos.

**Resolución**: registrar el dispositivo o rotar su clave. El comando imprime la clave nueva una sola vez:
```bash
python -m backend.admin alta-dispositivo <device>
```

---

## Incidente 6: `429 Too Many Requests`

**Síntoma**: un dispositivo específico recibe rechazo por rate limit.

**Esto NO es necesariamente un fallo** — es el límite de `60/minute` por API key funcionando como se diseñó. Antes de "arreglarlo", confirmar si el volumen es legítimo o anómalo:

```sql
SELECT device_id, COUNT(*) FROM audit_log
WHERE result = 'rejected_rate_limit' AND created_at > now() - INTERVAL '1 hour'
GROUP BY device_id
ORDER BY COUNT(*) DESC;
```

Si el volumen es legítimo (ej. el dispositivo necesita mandar más batches de los previstos), ajustar el límite en `backend/main.py` (`@limiter.limit("60/minute")`) requiere reiniciar el backend.

---

## Incidente 7: disco lleno en el edge

**Síntoma**: `LocalQueue.enqueue()` lanza `sqlite3.OperationalError: database or disk is full`.

**Estado actual del sistema**: no hay purga automática de eventos antiguos — esto es una limitación conocida y documentada (ver ADR 001 y deuda técnica en el PRD). Un evento que falla al encolarse por esta razón simplemente no se persiste; el diseño no corrompe eventos ya guardados anteriormente (verificado en `test_disco_lleno_al_encolar_no_pierde_estado_previo`).

**Resolución manual, mientras no exista purga automática**:
1. Liberar espacio en el dispositivo
2. Si es necesario, purgar manualmente eventos ya `synced` antiguos de la tabla local:
```sql
DELETE FROM events WHERE status = 'synced' AND synced_at < unixepoch('now', '-30 days');
```

---

## Incidente 8: los eventos se aceptan pero no aparecen en `GET /events`

**Síntoma**: la API responde `202`, pero el evento no se puede consultar. O responde `503` a todos los dispositivos.

**Diagnóstico**: el atraso del consumidor, en `backlog` dentro de `/metrics` con una clave de operador, o directamente:
```bash
docker exec telemetry_redpanda rpk group describe atlas-postgres
```

- **Atraso creciendo en todas las particiones**: el consumidor está parado o no da abasto. Arrancar otro con `python -m backend.consumidor` (hasta 12, uno por partición)
- **Atraso creciendo solo en una partición**: un dispositivo envía mucho más que el resto. Más consumidores no ayudan
- **`rejecting: true`**: el atraso superó `BACKLOG_MAX_EVENTS`. La API vuelve a aceptar sola cuando baja del 80 %; los eventos esperan en el disco de cada edge
- **Error «caducaron en Redpanda sin consumirse»** en el log de la API: el consumidor estuvo parado más de 7 días y **hubo pérdida**. Escalar

---

## Incidente 9: hay eventos en `telemetry.events.dlq`

**Qué son**: eventos aceptados que Postgres no pudo guardar, casi siempre porque reutilizan un `event_id` con otro contenido. Se conservan enteros y sin caducidad, con el motivo:
```bash
docker exec telemetry_redpanda rpk topic consume telemetry.events.dlq --num 10
```

---

## Incidente 10: un viaje no aparece en el panel

- **¿Están los dos lados?** El analizador necesita el dispositivo real y su `-sim`, con el mismo `replay` y `recording`
- **¿Está en marcha?** `python -m backend.analizador`. Al arrancar busca en las últimas 24 horas; para más, `--horas 72`
- **¿Siguen llegando eventos?** Espera a que pasen 5 segundos sin datos nuevos de ese viaje
- **Aviso «No se pudo analizar»**: el error está en el log del analizador. El viaje se repite solo si llegan más datos; para forzarlo, borrar su fila de `comparaciones`

---

## Incidente 11: un componente sale «Sin señal» en el panel

- **API, consumidor o analizador**: el proceso murió o no puede escribir en Postgres. Volver a arrancarlo; los eventos pendientes se recuperan solos
- **Postgres y Redpanda a la vez**: lo más probable es que se haya parado `python -m backend.salud`, no ellos. Comprobarlo con `docker ps`
- **Los errores suben**: el texto del último está en la misma fila, y el resto en el log de ese proceso. Un `503` cuenta como error de la API
- **El panel entero no carga**: Postgres está caído; ver el incidente 1

---

## Comandos de verificación de salud general

```bash
# Backend vivo (/metrics requiere X-Api-Key de un device registrado)
curl -H "X-Api-Key: <clave-de-un-device-registrado>" http://localhost:8001/metrics

# Estado de Postgres
docker exec telemetry_db pg_isready -U telemetry_user

# Health por dispositivo (dentro de /metrics)
curl -H "X-Api-Key: <clave-de-un-device-registrado>" http://localhost:8001/metrics | python3 -m json.tool
```

## Cuándo NO seguir este runbook y escalar

- Corrupción de datos sospechada en Postgres (no solo un evento rechazado, sino inconsistencia estructural)
- Cualquier señal de que una API key fue comprometida — revisar `audit_log` completo de ese `device_id` antes de rotar la clave, no solo bloquearla

