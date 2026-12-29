# Qué hacer si algo falla

Los comandos SQL se ejecutan en Postgres:

```bash
docker exec -it telemetry_db psql -U telemetry_user telemetry
```

## El dispositivo no consigue enviar

No hace falta reiniciarlo: los eventos están en su disco y se envían solos cuando vuelve el servidor.

1. `docker compose up -d` arranca Postgres y Redpanda si estaban parados.
2. `uvicorn backend.main:app --port 8001` arranca la API.

| Respuesta | Causa | Solución |
|---|---|---|
| `401` | Clave incorrecta | `python -m backend.admin alta-dispositivo <nombre>` crea una nueva. Ponla en el dispositivo y los envíos se reanudan |
| `429` | Más de 60 peticiones por minuto | Se reintenta solo. Si el volumen es normal, sube el límite en `backend/main.py` |
| `422` | Lote mal formado o de más de 500 eventos | Corrige el dispositivo: ese lote no se reintenta |
| `503` | Redpanda caído o demasiados eventos pendientes | Mira el apartado siguiente |

## Los eventos se aceptan pero no aparecen

Mira cuántos hay pendientes en cada partición:

```bash
docker exec telemetry_redpanda rpk group describe atlas-postgres
```

- **Crecen en todas:** falta un consumidor. Arranca otro con `python -m backend.consumidor`, hasta 12.
- **Crecen en una:** un dispositivo envía mucho más que el resto. Más consumidores no ayudan.
- **El log de la API dice que «caducaron en Redpanda sin consumirse»:** los consumidores estuvieron parados más de 7 días y se han perdido datos.

## Un evento fue rechazado

El motivo está en la auditoría:

```sql
SELECT device_id, action, result, detail, created_at
FROM audit_log ORDER BY created_at DESC LIMIT 20;
```

Los que Postgres no admitió se conservan aquí:

```bash
docker exec telemetry_redpanda rpk topic consume telemetry.events.dlq --num 10
```

## Las consultas van lentas

Postgres cancela las que pasan de 5 segundos. Para ver las que están en marcha:

```sql
SELECT pid, now() - query_start AS duracion, query
FROM pg_stat_activity WHERE state = 'active' ORDER BY duracion DESC;
```

`SELECT pg_terminate_backend(<pid>);` cierra una que se haya quedado bloqueada.

## El disco del dispositivo está lleno

Los eventos nuevos no se guardan, pero los anteriores siguen intactos. Libera espacio o borra de la cola los que ya se enviaron:

```sql
DELETE FROM events WHERE status = 'synced' AND synced_at < unixepoch('now', '-30 days');
```

Esta orden es para el archivo SQLite del dispositivo, no para Postgres.

## Un viaje no aparece en el panel

- Tienen que haber llegado el viaje real y el simulado.
- El analizador tiene que estar en marcha: `python -m backend.analizador`. Al arrancar mira las últimas 24 horas; con `--horas 72`, más.
- Si el panel dice que no se pudo analizar, el error está en el log del analizador.

## Un componente sale «Sin señal»

- **API, consumidor o analizador:** vuelve a arrancarlo. Lo pendiente se recupera solo.
- **Postgres y Redpanda a la vez:** seguramente se ha parado `python -m backend.salud`, no ellos. Compruébalo con `docker ps`.
- **El panel no carga datos:** Postgres está caído.

## Una clave se ha filtrado

Crea una nueva con `python -m backend.admin alta-dispositivo <nombre>`. La antigua deja de valer en 30 segundos, o en 10 minutos si Postgres está caído. Después revisa en `audit_log` qué se hizo con ella.
