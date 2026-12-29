"""ATLAS completo con viajes reales, para probarlo en el navegador.

    python demo.py            # abre el panel y espera órdenes
    python demo.py --caidas   # tira cada componente, comprueba que no se pierde nada y sale

No toca la base de datos ni el .env del proyecto: crea sus propios contenedores,
con contraseñas de un solo uso, y los borra al salir. Necesita Docker en marcha.
"""
import argparse
import os
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import webbrowser
from pathlib import Path

import requests

RAIZ = Path(__file__).parent
PUERTO = 8010
URL = f"http://localhost:{PUERTO}"
DB, REDPANDA = "atlas_demo_db", "atlas_demo_redpanda"
FUERA = 8  # s que pasa caído cada componente

# (dispositivo, coche, grabaciones, opciones, qué debería verse)
VIAJES = [
    ("coche-sano", "B", "VehicleB_calm_001[1-3]", [], "sin avisos"),
    ("rueda-baja", "D", "reduced_tire_pressure_RL_city_000[1-3]", [], "rueda baja, trasera izquierda, en el tercer viaje"),
    ("reloj-mal", "A", "VehicleA_city_002[0-2]", ["--desfase-ms", "120"], "reloj desajustado, unos +120 ms"),
    ("coche-lleno", "D", "passangers_full_calm_000[1-3]", [], "revisar rueda: una falsa alarma conocida, por el peso"),
]


def ejecutar(*orden, **opciones):
    return subprocess.run(orden, check=True, capture_output=True, text=True, **opciones).stdout.strip()


def puerto_libre() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def esperar(condicion, que: str, segundos: float = 90):
    limite = time.monotonic() + segundos
    while time.monotonic() < limite:
        try:
            valor = condicion()
            if valor:
                return valor
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(0.5)
    raise SystemExit(f"No se consiguió en {segundos:.0f} s: {que}")


class Demo:
    def __init__(self):
        self.carpeta = Path(tempfile.mkdtemp(prefix="atlas-demo-"))
        self.procesos = {}
        self.claves = {}
        broker = puerto_libre()
        # Las variables del entorno mandan sobre el .env, que queda sin usar.
        self.entorno = {
            **os.environ, "PYTHONPATH": str(RAIZ),
            "POSTGRES_HOST": "127.0.0.1", "POSTGRES_PORT": str(puerto_libre()), "POSTGRES_DB": "atlas",
            "POSTGRES_USER": "demo", "KAFKA_BROKERS": f"127.0.0.1:{broker}",
            "KAFKA_TOPIC": "demo.events", "KAFKA_GROUP": "demo", "ATLAS_COLAS": str(self.carpeta),
            **{v: secrets.token_urlsafe(16) for v in
               ("POSTGRES_PASSWORD", "APP_DB_PASSWORD", "CONSUMER_DB_PASSWORD", "ANALYST_DB_PASSWORD")},
        }

    # Arranque y cierre ----------------------------------------------------------

    def arrancar(self):
        e = self.entorno
        broker = e["KAFKA_BROKERS"].split(":")[1]
        ejecutar("docker", "run", "-d", "--name", DB, "-e", "POSTGRES_USER", "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB",
                 "-p", f"127.0.0.1:{e['POSTGRES_PORT']}:5432", "timescale/timescaledb:latest-pg15", env=e)
        ejecutar("docker", "run", "-d", "--name", REDPANDA, "-p", f"127.0.0.1:{broker}:{broker}", "redpandadata/redpanda:v26.2.8",
                 "redpanda", "start", "--node-id=0", "--smp=1", "--memory=1G", "--reserve-memory=0M", "--overprovisioned",
                 "--unsafe-bypass-fsync=false", f"--kafka-addr=external://0.0.0.0:{broker}",
                 f"--advertise-kafka-addr=external://127.0.0.1:{broker}")
        esperar(self._postgres_listo, "arrancar Postgres")
        esperar(self._redpanda_listo, "arrancar Redpanda")
        self._admin("preparar")
        for nombre in ("api", "consumidor", "analizador", "salud"):
            self.lanzar(nombre)
        esperar(self._api_lista, "arrancar la API")
        self.claves["operador"] = self._admin("alta-operador", "demo")

    def _postgres_listo(self):
        # Por TCP: durante la inicialización solo escucha en el socket local.
        return ejecutar("docker", "exec", DB, "psql", "-h", "127.0.0.1", "-U", "demo", "atlas", "-Atc", "SELECT 1") == "1"

    def _redpanda_listo(self):
        salud = ejecutar("docker", "exec", REDPANDA, "rpk", "cluster", "health", "-X", f"brokers={self.entorno['KAFKA_BROKERS']}")
        return any("Healthy:" in linea and "true" in linea for linea in salud.splitlines())

    @staticmethod
    def _api_lista():
        return requests.get(f"{URL}/panel", timeout=2).ok

    def lanzar(self, nombre):
        modulo = {"api": ["uvicorn", "backend.main:app", "--port", str(PUERTO)],
                  "salud": ["backend.salud", "--postgres", DB, "--redpanda", REDPANDA]}.get(nombre, [f"backend.{nombre}"])
        registro = open(self.carpeta / f"{nombre}.log", "a")
        # Sesión propia: Ctrl+C lo recibe la demo, que los para en orden.
        self.procesos[nombre] = subprocess.Popen([sys.executable, "-m", *modulo], cwd=RAIZ, env=self.entorno,
                                                 stdout=registro, stderr=registro, start_new_session=True)
        registro.close()

    def _admin(self, *orden):
        return ejecutar(sys.executable, "-m", "backend.admin", *orden, cwd=RAIZ, env=self.entorno)

    def cerrar(self):
        for p in self.procesos.values():
            p.terminate()
        for p in self.procesos.values():
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
        subprocess.run(["docker", "rm", "-f", "-v", DB, REDPANDA], capture_output=True)
        shutil.rmtree(self.carpeta, ignore_errors=True)

    # Viajes -----------------------------------------------------------------------

    def enviar(self, dispositivo, coche, grabaciones, opciones=()):
        """Un proceso que reproduce viajes por el camino de cualquier dispositivo."""
        for d in (dispositivo, f"{dispositivo}-sim"):
            if d not in self.claves:
                self.claves[d] = self._admin("alta-dispositivo", d)
        entorno = {**self.entorno, "ATLAS_CLAVE_REAL": self.claves[dispositivo],
                   "ATLAS_CLAVE_SIMULADO": self.claves[f"{dispositivo}-sim"]}
        with open(self.carpeta / "envios.log", "a") as registro:
            p = subprocess.Popen([sys.executable, "-m", "gemelo.reproducir", "--coche", coche, "--grabaciones", grabaciones,
                                  "--dispositivo", dispositivo, "--url", URL, *opciones],
                                 cwd=RAIZ, env=entorno, stdout=registro, stderr=registro, start_new_session=True)
        self.procesos[f"envio-{dispositivo}"] = p
        return p

    def _terminar_envio(self, p):
        if p.wait(180):
            raise SystemExit("Falló un envío:\n" + (self.carpeta / "envios.log").read_text()[-2000:])

    def enviar_iniciales(self):
        for p in [self.enviar(*viaje[:4]) for viaje in VIAJES]:
            self._terminar_envio(p)

    # Comprobaciones -----------------------------------------------------------------

    def recuento(self) -> dict:
        """Lo que los dispositivos guardaron en su disco frente a lo que hay en Postgres."""
        enviados = set()
        for cola in self.carpeta.glob("cola-*.db"):
            conn = sqlite3.connect(cola)
            enviados |= {fila[0] for fila in conn.execute("SELECT event_id FROM events")}
            conn.close()
        filas = ejecutar("docker", "exec", DB, "psql", "-h", "127.0.0.1", "-U", "demo", "atlas", "-Atc",
                         "SELECT event_id FROM events").split()
        return {"enviados": len(enviados), "guardados": len(enviados & set(filas)),
                "perdidos": len(enviados - set(filas)), "duplicados": len(filas) - len(set(filas))}

    def comprobar(self) -> bool:
        try:
            esperar(lambda: self.recuento()["perdidos"] == 0, "guardar todo", 60)
        except SystemExit:
            pass  # se informa de lo que falta
        r = self.recuento()
        print(f"  Enviados {r['enviados']}, guardados {r['guardados']}, perdidos {r['perdidos']}, duplicados {r['duplicados']}")
        return r["enviados"] > 0 and r["perdidos"] == r["duplicados"] == 0

    def caida(self, componente: str) -> bool:
        """Mata un componente con un viaje en marcha, sin avisarle, y lo vuelve a arrancar."""
        print(f"\nMatando {componente} durante {FUERA} s mientras se envía un viaje…")
        viaje = ("coche-caidas", "B", "VehicleB_city_0010")
        inicio = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(time.time() - 90))
        opciones = ["--inicio", inicio]
        antes = self.recuento()["enviados"]
        envio = self.enviar(*viaje, opciones)
        # En cuanto el dispositivo tiene eventos en su disco: quedan sin enviar.
        esperar(lambda: self.recuento()["enviados"] > antes, "empezar el envío", 30)
        if componente == "dispositivo":
            envio.send_signal(signal.SIGKILL)
            envio.wait()
        elif componente in self.procesos:
            self.procesos[componente].send_signal(signal.SIGKILL)
            self.procesos[componente].wait()
        else:
            ejecutar("docker", "kill", {"postgres": DB, "redpanda": REDPANDA}[componente])
        time.sleep(FUERA)
        if componente == "dispositivo":
            envio = self.enviar(*viaje, opciones)
        elif componente in ("postgres", "redpanda"):
            ejecutar("docker", "start", DB if componente == "postgres" else REDPANDA)
            esperar(self._postgres_listo if componente == "postgres" else self._redpanda_listo, f"arrancar {componente}")
        else:
            self.lanzar(componente)
        print(f"  {componente} en marcha otra vez; esperando a que se recupere")
        self._terminar_envio(envio)
        return self.comprobar()


COMPONENTES = ["dispositivo", "api", "consumidor", "redpanda", "postgres"]


def interactivo(demo: Demo):
    print(f"\nPanel:  {URL}/panel\nClave:  {demo.claves['operador']}\n\nQué deberías ver:")
    for dispositivo, *_, esperado in VIAJES:
        print(f"  {dispositivo:12} {esperado}")
    webbrowser.open(f"{URL}/panel")
    while True:
        print(f"\nEscribe qué matar ({', '.join(COMPONENTES)}), «contar» o «salir».")
        orden = input("> ").strip().lower()
        if orden == "salir":
            return
        if orden == "contar":
            demo.comprobar()
        elif orden in COMPONENTES:
            print("  Correcto" if demo.caida(orden) else "  FALLO: se perdió o duplicó algo")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--caidas", action="store_true", help="prueba todas las caídas y sale")
    args = parser.parse_args()

    if subprocess.run(["docker", "info"], capture_output=True).returncode:
        raise SystemExit("Docker no está en marcha: abre Docker Desktop y repite.")
    if not list((RAIZ / "datos" / "kontos").rglob("*.parquet")):
        raise SystemExit("Faltan los datos reales (111 MB). Descárgalos con: python -m gemelo.dataset")
    with socket.socket() as s:
        if s.connect_ex(("127.0.0.1", PUERTO)) == 0:
            raise SystemExit(f"El puerto {PUERTO} está ocupado. ¿Hay otra demo abierta?")
    # Restos de una demo que no pudo cerrarse.
    subprocess.run(["docker", "rm", "-f", "-v", DB, REDPANDA], capture_output=True)

    demo = Demo()
    # Cerrar la ventana de la terminal también limpia.
    for s in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, lambda *_: sys.exit(1))
    try:
        print("Arrancando (alrededor de medio minuto)…")
        demo.arrancar()
        if args.caidas:
            resultados = {c: demo.caida(c) for c in COMPONENTES}
            print("\n" + "\n".join(f"{'✓' if ok else '✗'} {c}" for c, ok in resultados.items()))
            return 0 if all(resultados.values()) else 1
        print("Enviando 12 viajes reales y sus simulaciones…")
        demo.enviar_iniciales()
        interactivo(demo)
        return 0
    except (KeyboardInterrupt, EOFError):
        return 0
    finally:
        print("\nBorrando los contenedores de la demo…")
        demo.cerrar()


if __name__ == "__main__":
    sys.exit(main())
