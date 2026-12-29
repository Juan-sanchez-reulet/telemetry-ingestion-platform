"""Cada proceso de ATLAS cuenta cómo está: CPU, memoria y errores (ADR 011).

    python -m backend.salud --postgres telemetry_db --redpanda telemetry_redpanda

La API, el consumidor y el analizador anotan un latido cada pocos segundos en la
tabla `procesos`. Este módulo, ejecutado aparte, lo hace por los contenedores de
Postgres y Redpanda, que no pueden hacerlo solos. Un componente que muere deja su
última fila, y por eso se nota: su latido envejece.
"""
import argparse
import logging
import os
import signal
import socket
import subprocess
import threading
import time

import psutil
import psycopg2

from backend.db.session import ANALISTA, PoolAgotado, PoolConexiones, conectar

logger = logging.getLogger(__name__)

CADA = 5.0
SIN_SENAL = 20  # s sin latido para dar un proceso por caído


class _Contador(logging.Handler):
    """Cuenta lo que el proceso ya registra como problema, de WARNING en adelante."""

    def __init__(self):
        super().__init__(logging.WARNING)
        self.errores, self.ultimo, self.ultimo_at = 0, None, None

    def emit(self, record):
        self.errores += 1
        try:
            texto = record.getMessage()
        except (TypeError, ValueError):  # un registro mal escrito no puede tumbar el proceso
            texto = str(record.msg)
        self.ultimo, self.ultimo_at = texto.replace("\x00", "").strip()[:200], record.created


class ProcesoPropio:
    def __init__(self):
        self._proceso = psutil.Process()
        self.contador = _Contador()
        # Uvicorn no pasa sus registros a la raíz, y ahí aparecen los errores 500.
        for nombre in (None, "uvicorn.error"):
            logging.getLogger(nombre).addHandler(self.contador)

    def leer(self) -> tuple[float, int]:
        """(segundos de CPU usados desde que arrancó, bytes de memoria)."""
        t = self._proceso.cpu_times()
        return t.user + t.system, self._proceso.memory_info().rss


class Contenedor:
    contador = None  # sus errores están en sus propios registros

    def __init__(self, nombre: str):
        self._nombre = nombre

    def leer(self) -> tuple[float, int]:
        salida = subprocess.run(
            ["docker", "exec", self._nombre, "cat", "/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.stat"],
            check=True, capture_output=True, text=True, timeout=10).stdout
        datos = dict(linea.split() for linea in salida.splitlines())
        # Sin la caché de ficheros, que el sistema recupera cuando la necesita. En
        # Postgres, `shmem` son sus shared_buffers.
        return int(datos["usage_usec"]) / 1e6, int(datos["anon"]) + int(datos["shmem"]) + int(datos["kernel"])


class Latido:
    """Anota el estado de `fuente` hasta que se detiene."""

    def __init__(self, componente: str, rol, fuente=None, instancia: str | None = None, cada: float = CADA):
        self._componente = componente
        self._instancia = instancia or f"{socket.gethostname()}:{os.getpid()}"
        self._fuente = fuente or ProcesoPropio()
        # Conexión propia: con el pool de trabajo agotado es cuando más falta hace.
        self._pool = PoolConexiones(abrir=lambda: conectar(rol), size=1)
        self._cada = cada
        self._parar = threading.Event()
        self._anterior = None
        self._hilo = threading.Thread(target=self._bucle, daemon=True)

    def iniciar(self) -> "Latido":
        self._hilo.start()
        return self

    def detener(self) -> None:
        """Parada ordenada: quita la fila, para que no parezca una caída."""
        self._parar.set()
        if self._hilo.ident:
            self._hilo.join(self._cada)
        try:
            with self._pool.conexion() as conn, conn.cursor() as cursor:
                cursor.execute("DELETE FROM procesos WHERE componente = %s AND instancia = %s",
                               (self._componente, self._instancia))
        except (psycopg2.Error, PoolAgotado):
            pass

    def latir(self) -> None:
        ahora, (cpu, memoria) = time.monotonic(), self._fuente.leer()
        cpu_pct = None
        # Un contenedor reiniciado vuelve a contar desde cero.
        if self._anterior and cpu >= self._anterior[1]:
            cpu_pct = 100 * (cpu - self._anterior[1]) / (ahora - self._anterior[0])
        self._anterior = (ahora, cpu)
        c = self._fuente.contador
        with self._pool.conexion() as conn, conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO procesos (componente, instancia, cpu_pct, memoria_mb, errores, ultimo_error, ultimo_error_at)
                VALUES (%s, %s, %s, %s, %s, %s, to_timestamp(%s))
                ON CONFLICT (componente, instancia) DO UPDATE SET
                    cpu_pct = EXCLUDED.cpu_pct, memoria_mb = EXCLUDED.memoria_mb, errores = EXCLUDED.errores,
                    ultimo_error = EXCLUDED.ultimo_error, ultimo_error_at = EXCLUDED.ultimo_error_at, visto_at = now()
            """, (self._componente, self._instancia, cpu_pct, memoria / 2**20,
                  c and c.errores, c and c.ultimo, c and c.ultimo_at))
            cursor.execute("DELETE FROM procesos WHERE componente = %s AND visto_at < now() - INTERVAL '1 day'",
                           (self._componente,))

    def _bucle(self) -> None:
        fallando = False
        while not self._parar.is_set():
            try:
                self.latir()
                fallando = False
            except (psycopg2.Error, psutil.Error, subprocess.SubprocessError, OSError, KeyError, ValueError):
                # Una vez por incidente: repetirlo cada 5 s inflaría la cuenta de errores.
                if not fallando:
                    logger.warning("No se pudo anotar el latido")
                fallando = True
            self._parar.wait(self._cada)


def leer_procesos(cursor) -> list[dict]:
    """Los vivos, los caídos hace menos de 10 minutos y, si un componente no tiene
    ninguno vivo, el último que se vio: un componente caído nunca desaparece."""
    cursor.execute("""
        SELECT componente, instancia, cpu_pct, memoria_mb, errores, ultimo_error, ultimo_error_at, visto_at, vivo
        FROM (
            SELECT *, visto_at > now() - make_interval(secs => %s) AS vivo,
                   row_number() OVER (PARTITION BY componente ORDER BY visto_at DESC) AS puesto
            FROM procesos
        ) p
        WHERE visto_at > now() - INTERVAL '10 minutes' OR puesto = 1
        ORDER BY componente, vivo DESC, instancia
    """, (SIN_SENAL,))
    return [{
        "component": componente, "instance": instancia, "alive": vivo, "last_seen": visto.isoformat(),
        "cpu_pct": cpu, "memory_mb": memoria, "errors": errores, "last_error": ultimo,
        "last_error_at": ultimo_at and ultimo_at.isoformat(),
    } for componente, instancia, cpu, memoria, errores, ultimo, ultimo_at, visto, vivo in cursor.fetchall()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--postgres", default="telemetry_db", help="nombre del contenedor")
    parser.add_argument("--redpanda", default="telemetry_redpanda", help="nombre del contenedor")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parar = threading.Event()
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: parar.set())
    latidos = [Latido(componente, ANALISTA, Contenedor(nombre), nombre).iniciar()
               for componente, nombre in (("postgres", args.postgres), ("redpanda", args.redpanda))]
    logger.info("Vigilando %s y %s", args.postgres, args.redpanda)
    parar.wait()
    for latido in latidos:
        latido.detener()


if __name__ == "__main__":
    main()
