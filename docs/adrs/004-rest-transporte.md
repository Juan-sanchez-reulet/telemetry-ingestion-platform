# 004: HTTP entre el dispositivo y la API

**Problema.** El dispositivo tiene que enviar sus eventos al servidor de forma sencilla y fácil de depurar.

**Decisión.** HTTP con un único endpoint, `POST /events/batch`, que recibe varios eventos a la vez. La clave se comprueba una vez por petición y cada evento se valida por separado.

**Alternativas**
- gRPC: más rápido, pero obliga a generar código para un formato que ya es sencillo.
- MQTT: habitual en IoT, pero necesita otro servidor y aquí los datos se envían por lotes.
- Una petición por evento: muchas más conexiones para lo mismo.

**Límites**
- HTTP con JSON ocupa más que gRPC. No se ha probado con miles de dispositivos a la vez.
