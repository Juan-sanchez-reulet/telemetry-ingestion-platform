# 006: pool de conexiones y una transacción por lote

**Problema.** Cada petición abría tres conexiones a Postgres y cada evento tenía su propia transacción. Añadir copias de la API no servía de nada, y con 32 clientes había errores 500.

**Decisión**
1. Cada copia de la API reutiliza un máximo de 10 conexiones.
2. Si no queda ninguna libre en 500 ms, responde `503` y el dispositivo reintenta.
3. Los eventos se validan antes de pedir la conexión.
4. Todo el lote se guarda en una transacción. Si Postgres rechaza algo, se repite evento por evento para apartar solo el que falla.
5. Las filas se insertan siempre en el mismo orden, para que dos transacciones con los mismos eventos no se bloqueen entre sí.

Desde [008](008-redpanda-y-contrapresion.md), quien guarda los eventos es el consumidor, con las mismas reglas.

**Resultado**, con lotes de 50 eventos ([datos](../../benchmarks/resultados/sesion1.json)):

| Copias de la API | Clientes | Antes, eventos/s | Después, eventos/s |
|---|---|---|---|
| 1 | 8 | 2.775 | 35.954 |
| 1 | 32 | 4.193 | 34.099 |
| 2 | 32 | 4.106 | 49.475 |
| 4 | 32 | 3.858 | 55.288 |

**Alternativas**
- PgBouncer: útil con muchas copias de la API. Con pocas, basta el pool de cada una.
- Rechazar el lote entero si falla un evento: uno solo bloquearía la cola del dispositivo.

**Límites**
- Las copias de la API por 10 conexiones no deben superar las 100 que admite Postgres. Nada lo impide.
