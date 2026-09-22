# ADR 004: HTTP REST como protocolo de transporte edge-backend

## Estado
Aceptado

## Contexto
El `SyncWorker` necesita un mecanismo para transmitir batches de eventos desde el edge hasta el backend, de forma simple de implementar y depurar, sin exigir infraestructura adicional que un dispositivo edge con recursos limitados no pueda sostener.

## Decisión
Usar HTTP REST, con un único endpoint `POST /events/batch` que recibe una lista de eventos en el cuerpo JSON de la petición — batch sync real, no una petición por evento individual.

## Alternativas consideradas

**gRPC**
Descartado: aporta tipado fuerte y mejor rendimiento en alto volumen, pero para el alcance de este proyecto añade una capa de complejidad (definición de `.proto`, generación de stubs) sin un beneficio proporcional al problema real que hay que resolver.

**MQTT**
Descartado: es el protocolo estándar en IoT para publish/subscribe de baja latencia, pero exige levantar y mantener un broker adicional — infraestructura extra que no se justifica cuando el patrón real es "sincronizar lotes periódicamente", no "streaming continuo de mensajes".

**Petición HTTP por evento individual (sin batching)**
Descartado por ineficiencia: multiplicaría el número de conexiones HTTP y el overhead de red por cada evento, cuando agruparlos en un batch consigue el mismo resultado con una fracción de las conexiones.

## Aprendizaje real: la granularidad del batch no es la misma que la granularidad de la autenticación

Durante el diseño de la autenticación por API key, surgió una confusión real: se asumió inicialmente que, igual que el resultado de cada evento dentro de un batch se evalúa individualmente (`synced`/`rejected`/`duplicate`), la validación de la API key también debería aplicarse evento por evento dentro del mismo batch.

Esto resultó ser una confusión entre dos tipos de granularidad distintos. La granularidad por evento (aplicada en el UPSERT y en el reporte de resultados) responde a una pregunta de **negocio**: "¿este dato en concreto es válido según las reglas de la tabla?" — cada evento puede fallar por razones independientes. La autenticación responde a una pregunta completamente distinta: "¿quién está hablando conmigo ahora mismo?" — y un batch entero es enviado por **un solo dispositivo, en una sola petición HTTP**; no hay "algunos eventos con clave válida y otros no" dentro del mismo batch, porque todo el batch proviene de la misma fuente. La API key se valida **una sola vez por petición**, antes de procesar ningún evento del batch — tanto por corrección conceptual como por ahorro de cómputo.

## Consecuencias

**Positivas:**
- Simplicidad de implementación y depuración — cualquier herramienta HTTP estándar (`curl`, `requests`, el navegador) puede interactuar con la API sin librerías especiales
- El batching reduce drásticamente el número de conexiones de red comparado con un evento por petición
- Escalar a un protocolo más eficiente (gRPC) en el futuro, si el volumen lo exigiera, no invalida el diseño de contrato de datos ya construido — solo cambiaría el transporte

**Negativas / limitaciones conocidas:**
- HTTP/REST tiene más overhead por mensaje que gRPC en escenarios de altísimo volumen — no evaluado a la escala de "10.000 devices" que menciona el enunciado como pregunta de entrevista, sería el primer punto a revisar si el rendimiento se volviera un cuello de botella real

