# 003: reintentar y descartar repetidos

**Problema.** Si el dispositivo no recibe respuesta, no sabe si el evento llegó o si se perdió la respuesta.

**Decisión.** Lo envía otra vez. Cada evento tiene un `event_id` único, y el servidor descarta los que ya tiene.

`sequence_number` resuelve otro problema: es un contador por dispositivo, y un salto indica que falta un evento.

**Alternativas**
- Enviar una sola vez: cualquier fallo de red perdería datos.
- Entrega exactamente una vez: no se puede garantizar entre dos máquinas con una red que falla. Reintentar y descartar da el mismo resultado final.

**Límites**
- El servidor recibe repetidos y tiene que reconocerlos. Cómo lo hace está en [007](007-identidad-idempotencia-y-rls.md).
