"""Capacidad del consumidor y retraso de extremo a extremo.

1. Acumula eventos en Redpanda sin consumidores y mide cuánto tardan N
   consumidores en pasarlos a Postgres.
2. A un ritmo constante, mide el retraso entre aceptar un evento y guardarlo.

    python benchmarks/bench_consumidor.py --salida benchmarks/resultados/consumidor.json

Usa topics propios (`bench.*`) y dispositivos `bench-*`, que borra al terminar.
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

RAIZ = Path(__file__).parent.parent
sys.path.insert(0, str(RAIZ))
os.environ["KAFKA_TOPIC"] = "bench.telemetry.events"
os.environ["KAFKA_GROUP"] = "bench"

from backend.broker import TOPIC_EVENTOS, Publicador, Vigilante, crear_topics  # noqa: E402
from backend.db.session import get_admin_connection  # noqa: E402

DEVICES = 1000


def sql(consulta):
    conn = get_admin_connection()
    with conn, conn.cursor() as cursor:
        cursor.execute("SET statement_timeout = 0")
        cursor.execute(consulta)
        filas = cursor.fetchall() if cursor.description else None
    conn.close()
    return filas


def limpiar():
    for tabla in ("events", "event_ids", "audit_log"):
        sql(f"DELETE FROM {tabla} WHERE device_id LIKE 'bench-%'")


def mensajes(cuantos, caliente=0.0):
    """`caliente`: fracción de eventos que envía un solo dispositivo."""
    ahora = time.time()
    for i in range(cuantos):
        device = "bench-0" if i < cuantos * caliente else f"bench-{i % DEVICES}"
        yield TOPIC_EVENTOS, device, {"recibido": ahora, "reintentos": 0, "evento": {
            "event_id": str(uuid4()), "device_id": device, "sequence_number": i + 1, "timestamp": ahora,
            "signal_type": "gps", "source_type": "simulated", "payload": {"lat": 40.4, "lon": -3.7},
            "schema_version": 1,
        }}


def publicar(publicador, lote):
    lote = list(lote)
    for i in range(0, len(lote), 5000):
        publicador.publicar(lote[i:i + 5000])


def arrancar(cuantos):
    return [subprocess.Popen([sys.executable, "-m", "backend.consumidor"], cwd=RAIZ,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for _ in range(cuantos)]


def parar(procesos):
    [p.terminate() for p in procesos]
    [p.wait() for p in procesos]


def vaciar(publicador, vigilante, consumidores, eventos, caliente):
    limpiar()
    publicar(publicador, mensajes(eventos, caliente))
    assert vigilante.medir() == eventos
    procesos = arrancar(consumidores)
    try:
        # Desde el primer evento guardado: excluye arrancar Python y repartir particiones.
        while vigilante.medir() == eventos:
            time.sleep(0.02)
        inicio, restantes = time.time(), vigilante.atraso
        while vigilante.medir():
            time.sleep(0.02)
        segundos = time.time() - inicio
    finally:
        parar(procesos)
    guardados = sql("SELECT COUNT(*) FROM events WHERE device_id LIKE 'bench-%'")[0][0]
    return {"prueba": "vaciado", "consumidores": consumidores, "caliente": caliente,
            "eventos_s": round(restantes / segundos), "perdidos": eventos - guardados}


def retraso(publicador, vigilante, ritmo, segundos):
    limpiar()
    procesos = arrancar(1)
    try:
        time.sleep(5)
        inicio = time.time()
        for tick in range(segundos * 20):
            publicar(publicador, mensajes(ritmo // 20))
            time.sleep(max(0, inicio + (tick + 1) / 20 - time.time()))
        while vigilante.medir():
            time.sleep(0.1)
    finally:
        parar(procesos)
    [(p50, p95, p99)] = sql("""
        SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
            ORDER BY 1000 * EXTRACT(EPOCH FROM persisted_at - received_at))
        FROM events WHERE device_id LIKE 'bench-%'""")[0]
    return {"prueba": "retraso", "ritmo": ritmo, "p50_ms": round(p50), "p95_ms": round(p95), "p99_ms": round(p99)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--eventos", type=int, default=150_000)
    ap.add_argument("--repeticiones", type=int, default=3)
    ap.add_argument("--salida")
    args = ap.parse_args()

    crear_topics()
    publicador, vigilante, pruebas = Publicador(timeout=30), Vigilante(), []
    if vigilante.medir():
        sys.exit("Quedan eventos de otra ejecución en bench.*: vacíelos o borre esos topics")
    for repeticion in range(args.repeticiones):
        casos = [lambda n=n: vaciar(publicador, vigilante, n, args.eventos, 0.0) for n in (1, 2, 4)]
        casos.append(lambda: vaciar(publicador, vigilante, 4, args.eventos, 0.5))
        casos.append(lambda: retraso(publicador, vigilante, 2000, 6))
        for caso in casos:
            pruebas.append({**caso(), "repeticion": repeticion + 1})
            print(json.dumps(pruebas[-1]), flush=True)
    limpiar()

    print("\nMedianas")
    grupos = {}
    for r in pruebas:
        grupos.setdefault((r["prueba"], r.get("consumidores"), r.get("caliente")), []).append(r)
    for clave, filas in grupos.items():
        medidas = [k for k in filas[0] if k in ("eventos_s", "p50_ms", "p95_ms", "p99_ms")]
        print(clave, {m: statistics.median(f[m] for f in filas) for m in medidas})
    if args.salida:
        Path(args.salida).write_text(json.dumps({"eventos": args.eventos, "pruebas": pruebas}, indent=1))


if __name__ == "__main__":
    main()
