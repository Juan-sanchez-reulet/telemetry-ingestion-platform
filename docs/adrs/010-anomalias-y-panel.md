# 010: avisos y panel

**Problema.** Decidir qué diferencias merecen un aviso. La más difícil es la rueda baja: gira entre un 0,1 % y un 0,3 % más rápido, casi lo mismo que varía una rueda sana.

**Decisión.** Lo peor es no avisar de una rueda baja, así que hay dos niveles, calculados con la mediana de tres viajes seguidos:

| Aviso | Cuándo |
|---|---|
| Revisar rueda | Gira más de un 0,07 % por encima de lo previsto |
| Rueda baja | Más de un 0,12 % |
| Reloj desajustado | Más de 50 ms |
| Respuesta anómala | El coche gira más de 50 ms antes o después de lo previsto |
| Datos perdidos | Se pudo comparar menos del 95 % del viaje |
| Señal ausente | El coche no mide una señal que el simulador sí calcula |

El analizador es un proceso aparte, para no frenar el guardado. El panel es una página sin datos, que los pide a la API con la clave de quien la abre.

**Resultado**, en viajes no usados para elegir los límites ([datos](../../benchmarks/resultados/anomalias.json)):

| Método | Ruedas bajas detectadas | Falsas alarmas |
|---|---|---|
| Revisar o rueda baja | 54 de 54 | 5 de 27 |
| Solo rueda baja | 49 de 54 | 0 de 27 |
| Sin simulador, comparando cada rueda con la media | 49 de 54 | 23 de 27 |

Son pocos casos, de un solo coche, y los grupos de tres viajes se solapan. No significa que nunca falle.

**Alternativas**
- Aprendizaje automático: con un solo coche con ruedas bajas, aprendería ese coche.
- Grafana: otro servicio que mantener, y no dibuja bien la comparación de un viaje.

**Límites**
- El primer aviso de rueda baja llega al tercer viaje.
- Las 5 falsas alarmas son del coche lleno: el simulador no conoce el peso.
- En conducción agresiva señala la rueda equivocada en 2 de 8 casos.
- Los avisos solo se ven en el panel. No se envían a nadie.
