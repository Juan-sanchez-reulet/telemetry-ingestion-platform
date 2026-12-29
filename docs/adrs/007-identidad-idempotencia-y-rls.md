# 007: identidad, duplicados y permisos

**Problema.** Un dispositivo podía escribir en nombre de otro, `GET /events` no pedía clave y el mismo evento con otra fecha se guardaba dos veces.

**Decisión**
1. El dispositivo se identifica por su clave, no por lo que diga el evento. Si no coinciden, el evento se rechaza.
2. La tabla `event_ids` guarda cada pareja `(device_id, event_id)` una sola vez, en la misma transacción que el evento.
3. También guarda un hash del contenido. Mismo identificador y mismo contenido es un reenvío; con otro contenido es un error.
4. Postgres decide qué filas ve cada dispositivo (RLS), aunque una consulta olvide el filtro.
5. Los operadores pueden leer todos los dispositivos, pero no escribir.

La API se conecta con un usuario sin privilegios y se niega a trabajar con uno que pueda saltarse RLS.

**Coste.** Entre un 23 % y un 26 % menos de eventos por segundo y un 76 % más de espacio con eventos pequeños ([datos](../../benchmarks/resultados/sesion2.json)).

**Alternativas**
- Confiar en `(event_id, timestamp)`: depende de que el dispositivo nunca cambie la fecha.
- Comprimir la tabla con TimescaleDB: no es compatible con RLS.

**Límites**
- RLS protege de una consulta mal escrita, no de alguien que controle la API.
- `event_ids` crece sin límite.
