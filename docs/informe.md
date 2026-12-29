# ATLAS: informe breve

ATLAS recibe datos de coches reales y simulados, los guarda sin perder los que acepta, los compara y avisa cuando algo no encaja. Este documento resume cómo está hecho, qué se ha medido y qué no hace. El detalle de cada decisión está en los [ADR](adrs/).

## Arquitectura

```
dispositivo ──► API ──► Redpanda ──► consumidores ──► Postgres ◄── analizador
(cola SQLite)                        (de 1 a 12)         │         (real frente a simulado)
                                                         └──► API ──► panel
```

| Pieza | Qué hace | Por qué |
|---|---|---|
| Dispositivo | Guarda cada evento en su disco antes de enviarlo | Sin red, los datos esperan en vez de perderse |
| API | Comprueba la clave, valida y publica en Redpanda | Responde `202` cuando el evento está en disco, sin esperar a la base de datos |
| Redpanda | Cola repartida en 12 particiones por dispositivo | Absorbe picos y caídas de Postgres, y permite varios consumidores |
| Consumidores | Guardan por lotes; confirman a Redpanda después del commit | Si mueren a medias, el lote se repite y no se duplica |
| Analizador | Compara cada viaje real con su simulación | Va aparte: su trabajo puede esperar y no debe frenar el guardado |

El contrato de los datos es [`telemetry_event.py`](../shared/telemetry_event.py), y las garantías, con su mecanismo, están en el [README](../README.md#system-guarantees).

## Resultados

### Rendimiento frente al código original

Mismo ordenador (Apple M4, 10 núcleos, Docker Desktop), misma carga (lotes de 50 eventos), dos consumidores y mediana de tres pruebas de 4 segundos. Solo cuentan los eventos ya guardados en Postgres. Datos en [`original_vs_v1.json`](../benchmarks/resultados/original_vs_v1.json).

| Instancias de la API | Clientes | Original, guardados/s | ATLAS, guardados/s | Mejora | p95 original | p95 ATLAS |
|---|---|---|---|---|---|---|
| 1 | 8 | 2.653 | 23.936 | 9,0× | 195 ms | 18 ms |
| 1 | 32 | 3.773 | 29.589 | 7,8× | 523 ms | 60 ms |
| 2 | 32 | 4.152 | 31.418 | 7,6× | 443 ms | 42 ms |
| 4 | 32 | 4.080 | 29.823 | 7,3× | 434 ms | 38 ms |

El p95 mide cuánto tarda la respuesta: en el original, el evento ya está guardado en Postgres; en ATLAS, está en el disco de Redpanda. No se perdió ni se duplicó ningún evento confirmado. Una petición de las 36.729 enviadas a ATLAS recibió un `503`, que un dispositivo reintenta.

### Recursos

Con cuatro instancias y 32 clientes. La CPU por evento cuenta hasta que todo está guardado.

| Componente | Original, CPU por evento | ATLAS, CPU por evento | Original, memoria | ATLAS, memoria |
|---|---|---|---|---|
| API | 331 µs | 43 µs | 210 MB | 285 MB |
| Consumidores | no hay | 18 µs | no hay | 208 MB |
| Postgres | 1.172 µs | 54 µs | 258 MB | 387 MB |
| Redpanda | no lo usa | 6 µs | no lo usa | 363 MB |
| **Total** | **1.503 µs** | **121 µs** | **468 MB** | **1.243 MB** |

ATLAS gasta unas 12 veces menos CPU por evento y, a cambio, 2,7 veces más memoria.

### Dónde está el cuello de botella

- **Antes, Postgres.** Gastaba el 78 % de la CPU: tres conexiones por petición y una transacción por evento. Añadir instancias de la API no servía (de 3.773 a 4.080 eventos/s con cuatro).
- **Ahora, el guardado con dos consumidores.** Con cuatro instancias la API acepta 52.541 eventos/s, pero se guardan unos 30.000, igual que con una. Lo que sobra espera en Redpanda.
- **Se amplía con más consumidores:** vaciando una cola, de 26.739 eventos/s con uno a 65.811 con cuatro (medianas de tres pruebas; una de las de cuatro bajó a 18.767 sin causa conocida). Un solo dispositivo que envía la mitad del tráfico lo reduce a 38.831.
- **El retraso** entre aceptar y guardar, a 2.000 eventos/s, es de 130 ms (p50) y 194 ms (p99).

### Caídas

`python demo.py --caidas` mata por turno el dispositivo, la API, un consumidor, Redpanda y Postgres, con un viaje en marcha: 860 eventos enviados, 860 guardados y ninguno duplicado. Una prueba anterior con 49 caídas dio el mismo resultado con 3.830 eventos, pero su script no está en el repositorio.

### Coche real y simulado

- **El simulador** se equivoca entre 0,21 y 0,55 °/s en la velocidad de giro de los coches A y B, en viajes que no se usaron para ajustarlo. La señal real varía entre 6,6 y 21 °/s ([ADR 009](adrs/009-coche-real-y-simulado.md)).
- **Los relojes** se igualan con un error p95 de 8,6 ms en el peor caso probado, con un segundo de desfase, deriva y un 10 % de eventos perdidos.
- **Los avisos**, en viajes que no sirvieron para elegir los umbrales ([ADR 010](adrs/010-anomalias-y-panel.md)):

| Caso | Detectados | Falsas alarmas |
|---|---|---|
| Rueda baja, contando los avisos de «revisar» | 54 de 54 | 5 de 27 |
| Rueda baja, solo el aviso seguro | 49 de 54 | 0 de 27 |
| Rueda baja, método sencillo sin simulador | 49 de 54 | 23 de 27 |
| Reloj 100 ms adelantado | 148 de 154 | 0 de 148 |
| Respuesta 100 ms más lenta | 142 de 154 | 0 de 142 |

Las falsas alarmas de reloj y de respuesta se cuentan en los viajes en que se pudieron medir.

## Limitaciones

### De las medidas
- Todo se midió en un portátil, con el generador de carga compitiendo por la misma CPU. Sirve para comparar versiones, no para saber cuánto aguantaría un servidor.
- Las pruebas son cortas. No se ha probado a mantener la carga durante horas.
- Las ruedas bajas son de un solo coche, son pocos casos y se solapan. 54 de 54 no significa que nunca falle.
- El error del reloj es el mejor caso posible: el volante simulado es una copia del real. Con dos sensores distintos sería mayor.

### Del modelo
- No conoce la carga del coche: las 5 falsas alarmas son del coche lleno.
- No modela derrapes, viento ni inclinación de la carretera, y no predice cuánto acelera el coche.
- Necesita el volante y la velocidad reales, así que no puede inventar un viaje. Con otro coche hay que volver a ajustarlo.
- El primer aviso de rueda baja llega al tercer viaje.

### De la plataforma
- **Un solo nodo de Redpanda y de Postgres.** Aguantan que muera el proceso, no que se pierda el disco.
- **Los eventos caducan a los 7 días en Redpanda** aunque nadie los haya guardado.
- **No hay TLS**, y Redpanda no pide contraseña: solo escucha en el propio ordenador. ATLAS no está preparado para exponerse a internet tal cual.
- **El límite de peticiones** es por instancia de la API: con cuatro, un dispositivo puede enviar cuatro veces más.
- **`/metrics` recorre toda la tabla de eventos.** Con muchos millones de filas será lento.
- **`event_ids` crece sin límite**, y la cola del dispositivo tampoco borra lo antiguo.
- **Los avisos y las caídas se ven en el panel**, pero no se envían a nadie, y de la CPU y la memoria no se guarda histórico.

## Extensiones pendientes

Por orden de utilidad: desplegarlo con TLS, enviar los avisos, borrar datos antiguos de forma automática, calcular las métricas por adelantado y usar tres nodos de Redpanda.
