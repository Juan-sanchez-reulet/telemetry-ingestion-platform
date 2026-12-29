# 005: espera entre reintentos

**Problema.** Reintentar sin parar satura un servidor que ya va mal. Y si el dispositivo se reinicia, no debe olvidar cuántas veces lo ha intentado.

**Decisión.** La espera se duplica con cada fallo, hasta una hora. En SQLite se guardan el número de fallos y la fecha del último, y la espera se calcula al leer la cola. Cada dispositivo la varía un poco para que no vuelvan todos a la vez.

| Respuesta | Qué hace el dispositivo |
|---|---|
| Sin red, `429` o `5xx` | Reintenta más tarde |
| `401` o `403` | Pausa los envíos y conserva los eventos hasta que la clave sea correcta |
| `422` | No reintenta: el lote está mal formado |

Mientras un evento espera su reintento, los nuevos esperan detrás para no perder el orden.

**Alternativas**
- Contar los reintentos en memoria: un reinicio los pondría a cero.
- Esperar siempre lo mismo: no da tiempo a recuperarse de una caída larga.
