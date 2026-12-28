# ADR 009: comparar un coche real con uno simulado

## Estado
Aceptado.

## Contexto
ATLAS compara telemetría física con su simulación. No hay vehículo propio, así que se reproducen grabaciones reales: el dataset de Kontos, Bódis y Vathy-Fogarassy ([doi 10.17632/x7n6jnjh36](https://data.mendeley.com/datasets/x7n6jnjh36/3), CC BY 4.0). Son 845 archivos de hasta 85,5 segundos, 18,9 horas a 100 Hz.

El repositorio no lo redistribuye: `python -m gemelo.dataset` lo descarga y comprueba cada archivo.

| Lo que trae el dataset | Qué se hace |
|---|---|
| Ninguna fecha: cada archivo empieza en 0,01 s | La hora es la de la reproducción (decisión 2) |
| Números guardados como texto | Se convierten al leer; un valor no numérico detiene la lectura |
| Un coche (C) sin velocidad de giro y con otro orden de columnas | Se busca por nombre; la señal ausente se omite |
| 375 archivos dicen que el ángulo está en segundos | Los valores son grados, como en el resto |

## Decisión

1. **Un evento es un segundo de datos**: 100 muestras de cada señal (`signal_type = vehicle_dynamics`). Las listas tienen todas el mismo largo. Una señal que el coche no mide se omite, porque un cero parecería una medida.
2. **La hora del evento es la de la reproducción.** El payload lleva `recording` (qué grabación) y `replay` (cuándo empezó esta reproducción). El `event_id` se deriva de dispositivo, reproducción, grabación y número de ventana: repetir la misma reproducción produce duplicados, que se absorben; empezar otra produce datos nuevos.
3. **El coche simulado es otro dispositivo**, con su propia clave. Compararlos exige una clave de operador, porque RLS impide que uno lea al otro.
4. **El simulador recibe el volante y la velocidad media.** Predice la velocidad de giro, la aceleración lateral y la velocidad de cada rueda. Es un modelo de bicicleta con subviraje, un retraso y una inercia, más el reparto entre ruedas en curva.
5. **El reloj se estima solo con el volante**, que es la misma entrada en los dos. Cada 20 segundos se busca el desfase, y una recta robusta separa desfase y deriva. Lo que quede entre las dos respuestas es retraso del coche, y se informa aparte.
6. **Si no se puede estimar, no se corrige, y se dice.** En línea recta el volante no aporta información.
7. **Los huecos no se rellenan.** Se informa de la cobertura: qué parte del viaje se pudo comparar.

## Por qué un segundo por evento

Medido con valores aleatorios y las tablas `events` y `event_ids`, y extrapolado a 18,9 horas:

| Un evento por… | Eventos/s por coche | Espacio |
|---|---|---|
| señal | 800 | 20,2 GB |
| muestra | 100 | 3,9 GB |
| segundo | 1 | 0,4 GB |

A cambio, un dato tarda hasta un segundo en salir, un evento rechazado o perdido cuesta un segundo entero, y SQL no puede filtrar por el valor de una muestra sin desplegar la lista.

## Resultados

### El simulador
Con viajes que no se usaron para ajustarlo ([`simulador.json`](../../benchmarks/resultados/simulador.json)). Entre paréntesis, cuánto varía la señal real:

| Coche | Estilo | Error del giro (RMSE) | Error lateral (RMSE) |
|---|---|---|---|
| A | tranquilo | 0,21 °/s (14,62) | 0,039 g (0,185) |
| A | ciudad | 0,27 °/s (6,59) | 0,030 g (0,080) |
| A | agresivo | 0,39 °/s (21,30) | 0,096 g (0,380) |
| B | tranquilo | 0,22 °/s (14,65) | 0,025 g (0,234) |
| B | ciudad | 0,23 °/s (6,79) | 0,026 g (0,064) |
| B | agresivo | 0,55 °/s (20,81) | 0,036 g (0,401) |

El coche de las pruebas con pasajeros y ruedas bajas no está identificado en el dataset. Por su batalla efectiva no es A ni B, y aquí se llama D. Se ajustó solo con viajes con pasajeros, y su error es mayor: hasta 1,38 °/s en conducción agresiva.

### Una rueda baja
Cuánto más rápido gira, en recta, la rueda baja del coche D respecto a lo previsto. El simulador nunca vio una rueda baja:

| Rueda baja | Tranquilo | Ciudad | Agresivo |
|---|---|---|---|
| Delantera izquierda | +0,14 % | +0,28 % | +0,18 % |
| Delantera derecha | +0,09 % | +0,31 % | +0,12 % |
| Trasera izquierda | +0,20 % | +0,19 % | +0,19 % |
| Trasera derecha | +0,10 % | +0,27 % | **−0,11 %** |

En 11 de los 12 casos, la rueda que más se desvía es la baja. Falla en la trasera derecha con conducción agresiva. Son medianas de muchos viajes, y en viajes sanos las ruedas de D se desvían hasta un 0,09 %: esto solo no basta para avisar. Los umbrales y las falsas alarmas están en el [ADR 010](010-anomalias-y-panel.md).

### Los relojes
89 viajes no usados en el ajuste, con el reloj estropeado a propósito ([`alineacion.json`](../../benchmarks/resultados/alineacion.json)). El error es el de la estimación a mitad del viaje:

| Desfase | Deriva | Eventos perdidos | Error, mediana | Error, p95 | Error p95 si se usara el giro |
|---|---|---|---|---|---|
| 50 ms | 0 | 0 | <0,1 ms | <0,1 ms | 23 ms |
| 50 ms | 0 | 10 % en cada lado | <0,1 ms | <0,1 ms | 27 ms |
| −700 ms | 300 ppm | 0 | 0,4 ms | 5,1 ms | 26 ms |
| 1 s | −500 ppm | 10 % en cada lado | 0,9 ms | 8,6 ms | 29 ms |

En 3 o 4 de los 89 viajes no se pudo estimar y no se corrigió nada.

**Es el mejor caso posible**: el volante del simulado es una copia del real. Con dos sensores independientes habría ruido y retraso propios, y el error sería mayor.

## Alternativas consideradas

- **Alinear con la velocidad de giro.** Es lo intuitivo, porque es lo que se compara. Pero un coche que tarda 100 ms más en girar parecería un reloj atrasado 100 ms, y la corrección borraría el fallo (`test_un_coche_que_tarda_mas_en_girar_no_se_toma_por_un_reloj_atrasado`).
- **Dar al simulador las cuatro ruedas por separado.** Acertaría siempre y ninguna rueda parecería anómala. Con la media, una rueda baja aporta un cuarto de su desviación: se ve el 75 % del efecto.
- **Repartir los viajes al azar entre ajuste y evaluación.** Archivos consecutivos son del mismo recorrido. Se corta por orden: el primer 60 % ajusta y el resto evalúa.

## Límites

- El simulador necesita la velocidad medida: predice cómo gira el coche, no cuánto acelera. `accel_long_g` se guarda, pero no se compara.
- No modela peralte, viento ni derrape. Con el neumático al límite, el error crece.
- Un desfase de más de 2 segundos no se busca.
- Las fuentes pueden medir a frecuencias distintas: la simulada se interpola en los instantes de la real. Está probado con 100, 50 y 20 Hz quedándose con una de cada N muestras; el dataset va siempre a 100 Hz.
