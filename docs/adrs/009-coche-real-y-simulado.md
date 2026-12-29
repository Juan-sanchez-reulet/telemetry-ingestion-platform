# 009: coche real frente a simulado

**Problema.** Hay que comparar lo que midió un coche con lo que debería haber medido, aunque sus relojes no coincidan.

**Datos.** 18,9 horas de conducción real a 100 Hz, de un [dataset público](https://doi.org/10.17632/x7n6jnjh36.3). Se envían como si llegaran en directo.

**Decisión**
1. Un evento contiene un segundo de datos. Enviar cada muestra por separado ocuparía unas diez veces más.
2. El simulador usa el modelo de bicicleta: con el ángulo de las ruedas y la velocidad media calcula el giro, la aceleración lateral y la velocidad de cada rueda.
3. No recibe el giro real ni cada rueda por separado. Si no, acertaría siempre.
4. Los relojes se igualan con el volante, que es la entrada de los dos. Con el giro, un coche que responde tarde parecería un reloj atrasado y el fallo quedaría oculto.
5. Si no se puede calcular el desfase, por ejemplo en línea recta, no se corrige y se indica.
6. Los huecos no se rellenan.

**Resultado del simulador**, en viajes no usados para ajustarlo ([datos](../../benchmarks/resultados/simulador.json)):

| Coche | Conducción | Error del giro | Cuánto varía el giro |
|---|---|---|---|
| A | tranquila | 0,21 °/s | 14,62 °/s |
| A | ciudad | 0,27 °/s | 6,59 °/s |
| A | agresiva | 0,39 °/s | 21,30 °/s |
| B | tranquila | 0,22 °/s | 14,65 °/s |
| B | ciudad | 0,23 °/s | 6,79 °/s |
| B | agresiva | 0,55 °/s | 20,81 °/s |

El coche de las pruebas con ruedas bajas es otro, al que llamamos D. Su error es mayor: hasta 1,38 °/s en conducción agresiva.

**Resultado de los relojes**, en 89 viajes con el reloj cambiado a propósito ([datos](../../benchmarks/resultados/alineacion.json)). En el caso más difícil, con 1 segundo de desfase, deriva y un 10 % de eventos perdidos, el error p95 fue de 8,6 ms. En 3 o 4 viajes no se pudo calcular.

**Alternativas**
- Repartir los viajes al azar entre ajuste y prueba: los archivos seguidos son del mismo recorrido y el resultado parecería mejor de lo que es. Se usa el primer 60 % para ajustar y el resto para probar.

**Límites**
- El volante simulado es una copia del real. Con dos sensores distintos, el error del reloj sería mayor.
- No modela derrapes, viento ni inclinación de la carretera.
- No busca desfases de más de 2 segundos.
