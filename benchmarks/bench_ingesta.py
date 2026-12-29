"""Benchmark de capacidad de POST /events/batch, en bucle cerrado.

Arranca N instancias de la API de un directorio de código, envía batches con C
clientes simultáneos y contrasta lo confirmado al cliente con lo guardado.
Si la versión usa Redpanda, arranca también `--consumidores` procesos y mide
aparte cuánto tarda en estar todo en Postgres (`guardados_s`).
Permite medir dos versiones con la misma carga:

    python benchmarks/bench_ingesta.py --codigo antes=/ruta/clon@bd_antes --codigo despues=.@bd_despues \\
        --salida benchmarks/resultados/comparacion.json

Con `--postgres` y `--redpanda` (nombres de los contenedores) mide también su CPU y
su memoria, además de las de la API y los consumidores.

Cada versión puede usar su propia base de datos (`@nombre`), ya preparada con su
esquema; por defecto, POSTGRES_DB. Usa las variables POSTGRES_* y APP_DB_* del entorno. Solo escribe filas de devices con
prefijo `bench-`, y las borra al terminar. Aun así, use una base de datos aparte.
"""
import argparse
import hashlib
import json
import multiprocessing as mp
import os
import platform
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path
from uuid import uuid4

import psutil
import psycopg2
import requests
from psycopg2.extras import execute_values

sys.path.insert(0, str(Path(__file__).parent.parent))
from backend.salud import Contenedor  # noqa: E402

PUERTO = 8101
DEVICES = 3000  # se rotan para no medir el rate limit (60/min por API key)
# Topics y grupo propios: no se mezclan con los de una instalación en marcha.
os.environ["KAFKA_TOPIC"] = "bench.telemetry.events"
os.environ["KAFKA_GROUP"] = "bench"
CASOS = [(1, 32, 1), (1, 8, 50), (1, 32, 50), (2, 32, 50), (4, 32, 50)]


def conectar():
    return psycopg2.connect(
        host="127.0.0.1", port=os.environ["POSTGRES_PORT"], dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
    )


def sql(consulta, *args):
    conn = conectar()
    with conn, conn.cursor() as cursor:
        cursor.execute(consulta, args)
        filas = cursor.fetchall() if cursor.description else None
    conn.close()
    return filas


def limpiar():
    sql("DELETE FROM events WHERE device_id LIKE 'bench-%%'")
    if sql("SELECT to_regclass('event_ids')")[0][0]:
        sql("DELETE FROM event_ids WHERE device_id LIKE 'bench-%%'")
    sql("DELETE FROM audit_log WHERE device_id LIKE 'bench-%%'")


def registrar_devices():
    conn = conectar()
    with conn, conn.cursor() as cursor:
        execute_values(
            cursor, "INSERT INTO devices (device_id, api_key_hash) VALUES %s ON CONFLICT DO NOTHING",
            [(f"bench-{i}", hashlib.sha256(f"clave-bench-{i}".encode()).hexdigest()) for i in range(DEVICES)],
        )
    conn.close()


def arrancar(codigo, instancias):
    procesos = [
        subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "backend.main:app", "--port", str(PUERTO + i),
             "--log-level", "critical", "--no-access-log"],
            cwd=codigo, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ) for i in range(instancias)
    ]
    for i in range(instancias):
        for _ in range(100):
            try:
                requests.get(f"http://127.0.0.1:{PUERTO + i}/docs", timeout=1)
                break
            except requests.RequestException:
                time.sleep(0.1)
        else:
            raise RuntimeError(f"la instancia {i} no arranca en {codigo}")
    return procesos


def arrancar_consumidores(codigo, cuantos):
    if not os.path.exists(os.path.join(codigo, "backend", "consumidor.py")):
        return []
    subprocess.run([sys.executable, "-c", "from backend.broker import crear_topics; crear_topics()"],
                   cwd=codigo, check=True)
    return [subprocess.Popen([sys.executable, "-m", "backend.consumidor"], cwd=codigo,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for _ in range(cuantos)]


def esperar_guardados(esperados, limite=120):
    """Segundos hasta que `esperados` eventos están en Postgres, o hasta el límite."""
    inicio = time.time()
    while time.time() - inicio < limite:
        if sql("SELECT COUNT(*) FROM events WHERE device_id LIKE 'bench-%%'")[0][0] >= esperados:
            break
        time.sleep(0.1)
    return time.time() - inicio


def generador(indice, hilos, instancias, batch, fin, cola):
    medidas = []

    def cliente(j):
        sesion, n = requests.Session(), 0
        while time.time() < fin:
            d = (indice * 997 + j * 131 + n * 17) % DEVICES
            n += 1
            eventos = [{
                "event_id": str(uuid4()), "device_id": f"bench-{d}", "sequence_number": n,
                "timestamp": time.time(), "signal_type": "gps", "source_type": "simulated",
                "payload": {"lat": 40.4, "lon": -3.7}, "schema_version": 1,
            } for _ in range(batch)]
            inicio, ok = time.perf_counter(), 0
            try:
                r = sesion.post(
                    f"http://127.0.0.1:{PUERTO + (j + indice) % instancias}/events/batch",
                    json={"events": eventos}, headers={"X-Api-Key": f"clave-bench-{d}"}, timeout=30,
                )
                codigo = str(r.status_code)
                if r.status_code in (200, 202):
                    ok = sum(x["status"] in ("synced", "accepted") for x in r.json()["results"])
            except requests.RequestException as e:
                codigo = type(e).__name__
            medidas.append((time.perf_counter() - inicio, codigo, ok))

    ts = [threading.Thread(target=cliente, args=(j,)) for j in range(hilos)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    cola.put(medidas)


class Recursos:
    """CPU y memoria de cada componente entre dos momentos."""

    def __init__(self, procesos: dict, contenedores: dict):
        self._fuentes = {n: [psutil.Process(p.pid) for p in ps] for n, ps in procesos.items() if ps}
        self._contenedores = {n: Contenedor(c) for n, c in contenedores.items() if c}

    def leer(self) -> dict:
        """{componente: (segundos de CPU, MB)}"""
        lecturas = {n: (sum(sum(p.cpu_times()[:2]) for p in ps), sum(p.memory_info().rss for p in ps))
                    for n, ps in self._fuentes.items()}
        lecturas |= {n: c.leer() for n, c in self._contenedores.items()}
        return {n: (cpu, round(memoria / 2**20)) for n, (cpu, memoria) in lecturas.items()}


def medir(codigo, instancias, clientes, batch, segundos, consumidores, contenedores):
    limpiar()
    lectores = arrancar_consumidores(codigo, consumidores)
    if lectores:
        time.sleep(4)  # reparto inicial de particiones
    procesos = arrancar(codigo, instancias)
    try:
        recursos = Recursos({"api": procesos, "consumidores": lectores}, contenedores)
        antes = recursos.leer()
        cola, n = mp.Queue(), min(4, clientes)
        inicio = time.time()
        gs = [mp.Process(target=generador, args=(i, clientes // n, instancias, batch, inicio + segundos, cola))
              for i in range(n)]
        [g.start() for g in gs]
        medidas = [m for _ in gs for m in cola.get()]
        [g.join() for g in gs]
        real = time.time() - inicio
        con_carga = recursos.leer()
        confirmados = sum(ok for *_, ok in medidas)
        cola_final = esperar_guardados(confirmados) if lectores else 0.0
        al_final = recursos.leer()
    finally:
        [p.terminate() for p in procesos + lectores]
        [p.wait() for p in procesos + lectores]

    # Solo las respuestas correctas cuentan para la latencia: un error rápido la falsearía.
    lat = sorted(1000 * t for t, codigo_http, _ in medidas if codigo_http in ("200", "202"))
    time.sleep(1)
    guardados, unicos = sql(
        "SELECT COUNT(*), COUNT(DISTINCT event_id) FROM events WHERE device_id LIKE 'bench-%%'")[0]

    def percentil(p):
        return round(lat[min(len(lat) - 1, int(p * len(lat)))], 1) if lat else None

    return {
        "eventos_s": round(confirmados / real), "guardados_s": round(confirmados / (real + cola_final)),
        "p50_ms": percentil(.5), "p95_ms": percentil(.95),
        "p99_ms": percentil(.99), "peticiones": len(medidas),
        "errores": sum(c not in ("200", "202") for _, c, _ in medidas), "codigos": dict(Counter(c for _, c, _ in medidas)),
        "confirmados_no_guardados": max(0, confirmados - guardados), "filas_duplicadas": guardados - unicos,
        # `cpu_pct`: mientras llegan peticiones; 100 es un núcleo. `cpu_us_evento`: hasta
        # que todo está guardado, así que incluye el trabajo que quedó en cola.
        "recursos": {n: {
            "cpu_pct": round(100 * (con_carga[n][0] - antes[n][0]) / real),
            "cpu_us_evento": round(1e6 * (al_final[n][0] - antes[n][0]) / max(1, confirmados), 1),
            "memoria_mb": con_carga[n][1],
        } for n in antes},
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--codigo", action="append", required=True, metavar="NOMBRE=RUTA")
    ap.add_argument("--segundos", type=int, default=10)
    ap.add_argument("--repeticiones", type=int, default=3)
    ap.add_argument("--pausa", type=int, default=20, help="segundos entre pruebas, para vaciar TIME_WAIT")
    ap.add_argument("--caso", action="append", metavar="INSTANCIAS,CLIENTES,LOTE", help="por defecto, todos")
    ap.add_argument("--consumidores", type=int, default=2, help="solo para versiones con Redpanda")
    ap.add_argument("--postgres", help="contenedor de Postgres, para medir sus recursos")
    ap.add_argument("--redpanda", help="contenedor de Redpanda, para medir sus recursos")
    ap.add_argument("--salida")
    args = ap.parse_args()

    casos = [tuple(map(int, c.split(","))) for c in args.caso] if args.caso else CASOS
    versiones, pruebas = {}, []
    for c in args.codigo:
        nombre, resto = c.split("=", 1)
        ruta, _, bd = resto.partition("@")
        versiones[nombre] = (os.path.abspath(ruta), bd or os.environ["POSTGRES_DB"])

    def usar(bd):  # la heredan las instancias de la API y conectar()
        os.environ["POSTGRES_DB"] = bd

    for _, bd in versiones.values():
        usar(bd)
        registrar_devices()
    for repeticion in range(args.repeticiones):
        for caso in casos:
            for nombre, (ruta, bd) in versiones.items():  # alternadas: el ruido afecta a ambas
                usar(bd)
                r = {"version": nombre, "instancias": caso[0], "clientes": caso[1], "batch": caso[2],
                     "repeticion": repeticion + 1, **medir(ruta, *caso, args.segundos, args.consumidores,
                                                      {"postgres": args.postgres, "redpanda": args.redpanda})}
                pruebas.append(r)
                print(json.dumps(r, ensure_ascii=False), flush=True)
                time.sleep(args.pausa)
    for _, bd in versiones.values():
        usar(bd)
        limpiar()
        sql("DELETE FROM devices WHERE device_id LIKE 'bench-%%'")

    print("\nMediana de eventos/s aceptados [mín-máx], guardados/s, p95 mediano, errores/peticiones")
    for caso in casos:
        for nombre in versiones:
            f = [r for r in pruebas if (r["version"], r["instancias"], r["clientes"], r["batch"]) == (nombre, *caso)]
            ev, p95 = [r["eventos_s"] for r in f], [r["p95_ms"] for r in f if r["p95_ms"] is not None]
            print(f"{caso} {nombre:8} {statistics.median(ev):7.0f} [{min(ev)}-{max(ev)}]  "
                  f"{statistics.median(r['guardados_s'] for r in f):7.0f}  "
                  f"{statistics.median(p95) if p95 else float('nan'):7.1f} ms  "
                  f"{sum(r['errores'] for r in f)}/{sum(r['peticiones'] for r in f)}")
            for n in f[0]["recursos"]:
                cpu, coste, memoria = (statistics.median(r["recursos"][n][k] for r in f)
                                       for k in ("cpu_pct", "cpu_us_evento", "memoria_mb"))
                print(f"    {n:13} {cpu:5.0f} % CPU  {coste:6.1f} µs/evento  {memoria:5.0f} MB")
    if args.salida:
        os.makedirs(os.path.dirname(args.salida) or ".", exist_ok=True)
        with open(args.salida, "w") as fichero:
            json.dump({
                "maquina": f"{platform.machine()} {platform.system()}, {os.cpu_count()} núcleos",
                "postgres": sql("SHOW server_version")[0][0], "segundos": args.segundos, "pruebas": pruebas,
            }, fichero, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
