# ADR 007: Identidad autenticada, idempotencia por dispositivo y RLS

## Estado
Aceptado. Sustituye la clave de idempotencia descrita en los ADR 002 y 003.

## Contexto
La auditoría inicial encontró que un dispositivo podía escribir en nombre de otro, que `GET /events` no pedía clave y que el mismo `event_id` con otra fecha se guardaba dos veces. Además, la API se conectaba como superusuario, y a un superusuario Postgres no le aplica RLS.

## Decisión

1. **La identidad sale siempre de la clave.** Un evento cuyo `device_id` no coincide se rechaza, se audita como `identity_mismatch` a nombre de quien lo envió y no afecta al resto del lote.
2. **`event_ids (device_id, event_id)`**, una tabla normal, garantiza la unicidad. Se escribe en la misma transacción que los eventos.
3. **Se guarda un hash del contenido.** Mismo identificador y mismo contenido es un reenvío (`duplicate`). Mismo identificador y otro contenido es un error (`rejected`), no un duplicado silencioso.
4. **RLS en `events`, `event_ids` y `audit_log`.** La API se conecta como `atlas_api`, sin privilegios para saltárselo, y fija el dispositivo con una variable local a la transacción. Sin identidad no se ve ni se escribe nada.
5. **Rol `atlas_lector`** para operadores: lee todos los dispositivos y no escribe. `/metrics` usa las mismas consultas para todos, y RLS decide el alcance.

## Casos límite

- **El campo `device_id` se acepta, pero es opcional.** Quitarlo del todo elimina la ambigüedad, pero también la detección: un edge configurado con la clave de otro dispositivo escribiría sus datos en la serie equivocada sin que nadie lo notara. Nuestro edge lo sigue enviando como comprobación.
- **La clave primaria de `events` incluye `device_id`.** Si no, un dispositivo podría ocupar el identificador de otro y hacer que su evento legítimo se descartara.
- **Un superusuario se salta RLS sin avisar.** La API comprueba su propio rol al abrir cada conexión y se niega a funcionar si puede saltárselo.
- **`NOINHERIT` es imprescindible.** `atlas_api` es miembro de `atlas_lector` para poder cambiar a ese rol. Si heredara sus permisos, también heredaría su política de "ver todo" en cada petición.
- **Autenticar ocurre antes de conocer la identidad.** Una función `SECURITY DEFINER` responde solo a "¿de quién es este hash?". La API no puede leer las tablas de claves.
- **Tras `SET LOCAL`, la variable queda en `''` y no en `NULL`.** La política trata ambos como "sin identidad".

## Qué protege y qué no
RLS evita que un error en una consulta, como un `WHERE` olvidado, exponga datos ajenos. No protege si alguien toma el control del proceso de la API: puede declarar cualquier identidad o cambiar a `atlas_lector`.

## Coste

Mediana de tres pruebas de 4 segundos, frente a la versión del ADR 006. Datos en [`sesion2.json`](../../benchmarks/resultados/sesion2.json).

| Instancias | Clientes | Antes (eventos/s) | Después (eventos/s) | p95 antes | p95 después |
|---|---|---|---|---|---|
| 1 | 8 | 35.401 | 27.323 | 14 ms | 18 ms |
| 4 | 32 | 58.672 | 43.334 | 35 ms | 50 ms |

Entre un 23% y un 26% menos de rendimiento. La cifra reúne todos los cambios de este ADR, no solo la tabla nueva.

Con un millón de eventos pequeños, `events` pasa de 231 a 254 MB y `event_ids` añade 152 MB: en total, un 76% más de espacio.

### Frente al código original

El código de los ADR 006 y 007 juntos, comparado con el commit `9ec0383` bajo la misma carga: lotes de 50 eventos, mediana de tres pruebas de 4 segundos. Datos en [`original_vs_actual.json`](../../benchmarks/resultados/original_vs_actual.json).

| Instancias | Clientes | Original (eventos/s) | Actual (eventos/s) | Mejora |
|---|---|---|---|---|
| 1 | 8 | 2.734 | 26.455 | 9,7× |
| 1 | 32 | 3.887 | 27.119 | 7,0× |
| 2 | 32 | 4.055 | 39.115 | 9,6× |
| 4 | 32 | 4.311 | 43.994 | 10,2× |

Todo se ejecutó en un portátil (Apple M4, Postgres en Docker Desktop), con el generador de carga en la misma máquina.

## Retención
`event_ids` crece sin límite. El edge reintenta sin fecha de caducidad, así que ningún plazo es totalmente seguro por sí solo. La clave primaria de `events` cubre el caso normal: si se purga un identificador, un reenvío idéntico sigue siendo un duplicado mientras el evento exista. Purgar solo pierde la detección de identificadores reutilizados con otra fecha. Queda pendiente fijar el plazo y automatizarlo.

## Alternativas descartadas

- **Confiar en `(event_id, timestamp)`.** Más barato, pero la garantía depende de que el cliente nunca cambie la fecha.
- **Compresión de Timescale en `events`.** Es incompatible con RLS. Se prioriza el aislamiento. Más adelante, los datos antiguos podrían pasar a un almacenamiento aparte, comprimido y accesible solo para operadores.
