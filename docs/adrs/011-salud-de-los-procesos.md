# ADR 011: vigilar CPU, memoria y errores

## Estado
Aceptado.

## Contexto
`/metrics` mostraba los eventos: latencias, atraso, huecos. No decía nada de los procesos que los mueven. Un consumidor muerto solo se notaba cuando crecía el atraso, y nadie medía la CPU, la memoria ni los errores.

## Decisión

1. **Cada proceso anota un latido cada 5 segundos** en la tabla `procesos`: CPU, memoria, errores desde que arrancó y el último error. Una fila por proceso, que se sobrescribe.
2. **Un error es lo que el proceso ya registra** con nivel WARNING o superior. No hay que acordarse de contar cada caso, y lo que sale en el panel es lo mismo que está en el log. Los avisos sobre los coches son INFO: el problema es del coche.
3. **Postgres y Redpanda los mide un proceso aparte**, `python -m backend.salud`, que lee los contadores de sus contenedores. Descuenta la caché de ficheros, que el sistema recupera cuando la necesita.
4. **Un componente caído no desaparece.** A los 20 segundos sin latido sale «Sin señal», y su última fila se conserva mientras no haya otro igual en marcha. Una parada ordenada borra la fila, para no parecer una caída.
5. **Solo lo ven los operadores**, en `components` dentro de `/metrics` y en el panel. RLS impide que un proceso escriba el latido de otro.
6. **Los rechazos se cuentan aparte**, desde `audit_log`: una clave inválida es un error de quien llama, no del proceso.

## Alternativas consideradas

- **Prometheus y Grafana.** Es lo habitual con muchas máquinas: guarda el histórico y permite alertas. Aquí serían dos servicios más que desplegar para cinco componentes. Es el paso siguiente si ATLAS crece.
- **Que la API pregunte a los demás.** Tendría que saber dónde está cada consumidor, y se pueden arrancar hasta 12.
- **Publicar los latidos en Redpanda.** Con Redpanda caído no se vería justo ese fallo. Con Postgres caído tampoco se ve la tabla, pero entonces la API responde `503` y el panel lo dice.

## Límites

- Solo se guarda el último valor, no el histórico.
- La API tiene ahora un permiso de escritura, limitado a sus propios latidos.
- `python -m backend.salud` usa la orden `docker`: tiene que ejecutarse en la misma máquina que los contenedores. Si se para, Postgres y Redpanda salen como «Sin señal» aunque funcionen.
- Nadie recibe un mensaje cuando algo cae: hay que mirar el panel.
