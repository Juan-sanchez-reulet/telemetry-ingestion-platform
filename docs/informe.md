# ATLAS: resultados y limitaciones

ATLAS recibe datos de coches reales y simulados, los compara y avisa cuando algo no encaja. Aquí están las medidas y lo que no hace. Cómo funciona está en [Arquitectura](architecture.md).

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

- **Antes, Postgres.** Gastaba el 78 % de la CPU, porque cada petición abría tres conexiones y cada evento tenía su propia transacción. Con cuatro instancias de la API apenas se guardaba más que con una.
- **Ahora, el guardado con dos consumidores.** Con cuatro instancias la API acepta 52.541 eventos/s, pero se guardan unos 30.000, igual que con una. El resto espera en Redpanda.
- **Se amplía con más consumidores:** vaciando una cola, de 26.739 eventos/s con uno a 65.811 con cuatro (medianas de tres pruebas; una de las de cuatro bajó a 18.767 sin causa conocida). Un solo dispositivo que envía la mitad del tráfico lo reduce a 38.831.
- **El retraso** entre aceptar y guardar, a 2.000 eventos/s, es de 130 ms (p50) y 194 ms (p99).

### Caídas

`python demo.py --caidas` mata por turno el dispositivo, la API, un consumidor, Redpanda y Postgres, con un viaje en marcha: 860 eventos enviados, 860 guardados y ninguno duplicado.

### Coche real y simulado

- **El simulador** se equivoca entre 0,21 y 0,55 °/s en la velocidad de giro de los coches A y B, en viajes que no se usaron para ajustarlo. La señal real varía entre 6,6 y 21 °/s ([decisión 009](adrs/009-coche-real-y-simulado.md)).
- **Los relojes** se igualan con un error p95 de 8,6 ms en el peor caso probado, con un segundo de desfase, deriva y un 10 % de eventos perdidos.
- **Los avisos**, en viajes que no sirvieron para elegir los umbrales ([decisión 010](adrs/010-anomalias-y-panel.md)):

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

## Qué falta

Por orden de utilidad: desplegarlo con TLS, enviar los avisos, borrar datos antiguos de forma automática, calcular las métricas por adelantado y usar tres nodos de Redpanda.
