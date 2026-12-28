# ADR 010: avisos y panel

## Estado
Aceptado.

## Contexto
La comparación del ADR 009 da números. Faltaba decidir cuáles merecen un aviso, calcularlos sin que nadie lo pida y poder verlos.

El caso difícil es la rueda baja: gira en torno a un 0,1-0,3 % más rápido, casi lo mismo que varía una rueda sana entre un viaje y otro.

## Decisión

1. **Lo peor es no avisar de una rueda baja.** Es una decisión de producto, no estadística, y fija los umbrales. Hay dos niveles, sobre la mediana de tres viajes seguidos:
   - **Revisar**, desde +0,07 %: el umbral más alto que no dejó pasar ninguna rueda baja en los viajes usados para elegirlo. Acepta falsas alarmas.
   - **Rueda baja**, desde +0,12 %: no dio falsas alarmas en ninguno de los viajes probados.
2. **Tres viajes, no uno.** Con un solo viaje, el umbral de 0,07 % señalaba 17 de 46 viajes sanos. El precio es que el primer aviso llega al tercer viaje.
3. **Los demás avisos** son fijos: reloj a más de 50 ms, respuesta a más de 50 ms de lo previsto, menos del 95 % del viaje comparado y señales que el coche no mide. Lo que no se pudo medir no genera un aviso.
4. **Un proceso aparte, el analizador**, busca viajes pendientes cada 5 segundos. Lo hecho se deduce de la tabla `comparaciones`: si muere, continúa donde estaba, y si llegan datos tarde, repite ese viaje.
5. **Rol propio, `atlas_analista`**: lee eventos y solo escribe en `comparaciones`. La tabla tiene RLS: un dispositivo ve sus viajes y un operador los de todos.
6. **El panel es una página estática en `/panel`.** No contiene datos: los pide a la API con la clave de quien la abre. Los nombres los eligen los dispositivos, así que se insertan siempre como texto, y la política de seguridad de la página solo permite ejecutar su propio script.

## Resultados

Viajes que no ajustaron el simulador ni sirvieron para elegir los umbrales ([`anomalias.json`](../../benchmarks/resultados/anomalias.json)). Cada caso es una terna de viajes seguidos:

| | Revisar o rueda baja | Solo rueda baja |
|---|---|---|
| Rueda baja, ciudad | 38 de 38 | 38 de 38 |
| Rueda baja, tranquilo | 8 de 8 | 5 de 8 |
| Rueda baja, agresivo | 8 de 8 | 6 de 8 |
| **Rueda baja, total** | **54 de 54** | **49 de 54** |
| **Coche sano: falsas alarmas** | **5 de 27** | **0 de 27** |

- Las 5 falsas alarmas son del coche con todos los asientos ocupados. El peso también cambia cuánto gira cada rueda, y el simulador no conoce la carga.
- En conducción agresiva el aviso señala la rueda equivocada en 2 de 8 casos.
- Con un desfase de reloj de 100 ms avisa en 148 de 154 viajes, y sin él en ninguno. Con 100 ms más de retraso al girar, en 142 de 154, y sin él en ninguno. En el resto no pudo medirse.

### Frente a un método sencillo
Sin simulador se puede comparar cada rueda con la media de las cuatro. Con la misma regla para elegir el umbral (que no deje pasar ninguna rueda baja en la primera mitad), en la segunda señala 49 de 54 ruedas bajas y da **23 falsas alarmas de 27**. No sirve, porque las ruedas de un coche sano ya giran distinto entre sí. La ventaja del simulador está sobre todo en que se ajustó a cada rueda de ese coche.

**Lo que estos números no dicen.** Son pocos casos, de un solo coche, y las ternas se solapan, así que no son independientes. 54 de 54 no significa que nunca falle. Con otro coche habría que ajustar el simulador y repetir la medida.

## Alternativas consideradas

- **Un modelo de aprendizaje automático.** Con un solo coche con ruedas bajas aprendería ese coche. Una mediana y dos umbrales se pueden explicar y comprobar.
- **Un único umbral.** O deja pasar ruedas bajas o da el mismo peso a una duda que a una certeza.
- **Calcular en el consumidor.** Uniría la velocidad de guardado a un cálculo que puede esperar y que puede fallar.
- **Grafana.** Otro servicio que desplegar, y no dibuja bien la comparación de un viaje.

## Límites

- El analizador es un solo proceso. Dos a la vez harían el trabajo dos veces, sin dañar los datos.
- Los avisos se ven en el panel, pero no se envían a nadie.
- `/metrics` recorre toda la tabla de eventos, y el panel la consulta cada 10 segundos.
