# 011: estado de los componentes

**Problema.** Si un consumidor moría, solo se notaba cuando se acumulaban eventos.

**Decisión**
1. Cada proceso anota cada 5 segundos su CPU, su memoria y sus errores en la tabla `procesos`.
2. `python -m backend.salud` hace lo mismo por Postgres y Redpanda, leyendo sus contenedores.
3. Tras 20 segundos sin noticias, el panel muestra «Sin señal». Si el proceso se cerró bien, borra su fila y no parece una caída.
4. Solo lo ven los operadores.

**Alternativas**
- Prometheus y Grafana: es lo habitual con muchas máquinas y sería el siguiente paso. Para cinco componentes son dos servicios más.
- Usar Redpanda para estos datos: si cae Redpanda, no se vería.

**Límites**
- Solo se guarda el último valor.
- `backend.salud` tiene que ejecutarse en la misma máquina que los contenedores.
- Nadie recibe un mensaje cuando algo cae.
